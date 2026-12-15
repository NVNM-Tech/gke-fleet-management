// Copyright 2024 Google LLC
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package fleetclient

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"text/template"
	"time"

	fleet "google.golang.org/api/gkehub/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	// Fleet API service poll interval.
	reconcileInterval = 10 * time.Second
	// Template for the Kubernetes Secret name, {{.MembershipID}}.{{.Region}}.{{.ProjectNum}}.
	clusterSecretNameTemplate = "%s.%s.%s"
	// Annotation that marks a cluster Secret as owned (and prunable) by this plugin.
	// Must match the annotation in clusterSecretTemplate.
	managedByAnnotation = "fleet.gke.io/managed-by-fleet-plugin"
	// Default MIN_MEMBERSHIPS: an empty listing never prunes.
	DefaultMinMemberships = 1
	// Default PRUNE_GRACE_CYCLES: 3 consecutive listings, about 30s at reconcileInterval.
	DefaultPruneGraceCycles = 3
	// Template for the Kubernetes Secret manifest.
	clusterSecretTemplate = `
apiVersion: v1
kind: Secret
metadata:
  name: {{.Name}}
  namespace: argocd
  labels:
    argocd.argoproj.io/secret-type: cluster
    region: {{.Region}}
    clusterName: {{.ClusterName}}
    clusterType: {{.ClusterType}}
  annotations:
    fleet.gke.io/managed-by-fleet-plugin: "true"
type: Opaque
stringData:
  name: {{.Name}}
  server: {{.ConnectGatewayURL}}
  config: |
    {
      "execProviderConfig": {
        "command": "argocd-k8s-auth",
        "args": ["gcp"],
        "apiVersion": "client.authentication.k8s.io/v1beta1"
      },
      "tlsClientConfig": {
        "insecure": false,
        "caData": ""
      }
    }
`
)

// FleetSync is a client that periodically polls the GKE Fleet API and caches fleet information.
type FleetSync struct {
	svc *fleet.Service
	// GCP project number of fleet host project.
	ProjectNum string
	// A cached map from Membership full resource name to a list of Scope IDs.
	MembershipTenancyMapCache map[string][]string
	// A cached map from Scope IDs to a list of Membership full resource names.
	ScopeTenancyMapCache map[string][]string
	// Gates deletion of cluster Secrets whose membership is missing from a listing.
	pruneGuard *PruneGuard
	// Distinct memberships returned by the last successful ListMemberships.
	// MembershipTenancyMapCache can be larger: bindings add their memberships too.
	listedMemberships int
}

// NewFleetSync creates a new FleetSync and starts its periodical reconciliation.
// guard decides when a cluster Secret whose membership is absent from the
// Fleet listing may be deleted.
func NewFleetSync(ctx context.Context, projectNum string, guard *PruneGuard) (*FleetSync, error) {
	service, err := fleet.NewService(ctx)
	if err != nil {
		return nil, err
	}
	if guard == nil {
		guard = NewPruneGuard(DefaultMinMemberships, DefaultPruneGraceCycles)
	}
	c := &FleetSync{
		svc:        service,
		ProjectNum: projectNum,
		pruneGuard: guard,
	}

	// Build the initial fleet topology before handling RPCs.
	if err := c.Refresh(ctx); err != nil {
		return nil, err
	}

	c.startReconcile(ctx)
	return c, nil
}

func (c *FleetSync) startReconcile(ctx context.Context) {
	go func() {
		for {
			time.Sleep(reconcileInterval)
			if err := c.Refresh(ctx); err != nil {
				fmt.Printf("Error refreshing fleet: %v\n", err)
			}
		}
	}()
}

// Result encapsulates the response from the fleet service.
type Result struct {
	ServerURL string `json:"server"`
	Name      string `json:"name"`
	NameShort string `json:"nameShort"`
}

// PluginResults returns the results of the plugin.
func (c *FleetSync) PluginResults(ctx context.Context, scopeID string) ([]Result, error) {
	if c.MembershipTenancyMapCache == nil || c.ScopeTenancyMapCache == nil {
		return nil, fmt.Errorf("fleet is empty")
	}
	var results []Result

	// Scope mode. Only include memberships in the specified scope.
	if scopeID != "" {
		if c.ScopeTenancyMapCache[scopeID] == nil {
			return nil, fmt.Errorf("unknown scope ID to the Fleet plugin: %s", scopeID)
		}
		for _, name := range c.ScopeTenancyMapCache[scopeID] {
			results = append(results, resultFromMembership(name, c.ProjectNum))
		}
		return results, nil
	}

	// Include all member clusters in the Fleet.
	for name := range c.MembershipTenancyMapCache {
		results = append(results, resultFromMembership(name, c.ProjectNum))
	}
	return results, nil
}

func resultFromMembership(name, projectNum string) Result {
	parts := strings.Split(name, "/")
	region, membershipID := parts[3], parts[5]
	return Result{
		ServerURL: connectGatewayURL(projectNum, region, membershipID),
		Name:      fmt.Sprintf(clusterSecretNameTemplate, membershipID, region, projectNum),
		NameShort: fmt.Sprint(membershipID),
	}
}

func connectGatewayURL(projectNum, region, membershipID string) string {
	if region == "global" {
		return fmt.Sprintf("https://connectgateway.googleapis.com/v1/projects/%s/locations/%s/gkeMemberships/%s", projectNum, region, membershipID)
	}
	return fmt.Sprintf("https://%s-connectgateway.googleapis.com/v1/projects/%s/locations/%s/gkeMemberships/%s", region, projectNum, region, membershipID)
}

// Refresh polls fleet API, rebuilds the local cached fleet topology map, and updates cluster secrets.
func (c *FleetSync) Refresh(ctx context.Context) error {
	mems, err := c.listMemberships(ctx, c.ProjectNum)
	if err != nil {
		return fmt.Errorf("failed to list memberships: %w", err)
	}

	scopes, err := c.listScopes(ctx, c.ProjectNum)
	if err != nil {
		return fmt.Errorf("failed to list scopes: %w", err)
	}

	mbs, err := c.listMembershipBindings(ctx, c.ProjectNum)
	if err != nil {
		return fmt.Errorf("failed to list membership bindings: %w", err)
	}

	// Build one map from Memberships to a list of Scopes that the membership cluster is associated with,
	// and one reverse indexed map from Scopes to Memberships.
	memTenancyMap := make(map[string][]string)
	for _, mem := range mems {
		membershipName := mem.Name
		memTenancyMap[membershipName] = make([]string, 0)
	}

	scopeTenancyMap := make(map[string][]string)
	for _, s := range scopes {
		scopeID := s.Name
		scopeTenancyMap[scopeID] = make([]string, 0)
	}

	for _, binding := range mbs {
		// bindingName is in the format of
		// `projects/{project}/locations/{location}/memberships/{membership}/bindings/{membershipbinding}`
		bindingName := binding.Name
		parts := strings.Split(bindingName, "/")
		if len(parts) != 8 || parts[0] != "projects" || parts[2] != "locations" || parts[4] != "memberships" || parts[6] != "bindings" {
			fmt.Printf("Invalid binding resource name format: %s\n", bindingName)
			continue
		}

		// Add the scope to the list for this membership
		membership := strings.Join(parts[:6], "/")
		scopeParts := strings.Split(binding.Scope, "/")
		if len(scopeParts) == 0 {
			fmt.Printf("Invalid scope in binding (%s): %s\n", bindingName, binding.Scope)
			continue
		}

		scope := scopeParts[len(scopeParts)-1]
		memTenancyMap[membership] = append(memTenancyMap[membership], scope)
		scopeTenancyMap[scope] = append(scopeTenancyMap[scope], membership)
	}

	listed := make(map[string]struct{}, len(mems))
	for _, mem := range mems {
		listed[mem.Name] = struct{}{}
	}

	// Refresh cache.
	c.MembershipTenancyMapCache = memTenancyMap
	c.ScopeTenancyMapCache = scopeTenancyMap
	c.listedMemberships = len(listed)

	// Update cluster Secrets.
	if err := c.reconcileClusterSecrets(ctx); err != nil {
		return fmt.Errorf("failed to reconcile cluster secrets: %w", err)
	}
	return nil
}

func (c *FleetSync) reconcileClusterSecrets(ctx context.Context) error {
	// Construct a map of cluster secrets, from name to manifest.
	clusterSecrets := make(map[string]string)
	for membership := range c.MembershipTenancyMapCache {
		parts := strings.Split(membership, "/")
		region := parts[3]
		membershipID := parts[5]
		clusterType := "unknown"
		switch {
		case strings.HasSuffix(membershipID, "-auto"):
			clusterType = "auto"
		case strings.HasSuffix(membershipID, "-std"):
			clusterType = "std"
		default:
			seg := strings.Split(membershipID, "-")
			if len(seg) > 0 {
				clusterType = seg[len(seg)-1]
			}
		}
		secretName := fmt.Sprintf(clusterSecretNameTemplate, parts[5], parts[3], c.ProjectNum)
		param := struct {
			Name              string
			ConnectGatewayURL string
			Region            string
			ClusterName       string
			ClusterType       string
		}{
			Name:              secretName,
			ConnectGatewayURL: connectGatewayURL(c.ProjectNum, parts[3], parts[5]),
			Region:            region,
			ClusterName:       membershipID,
			ClusterType:       clusterType,
		}
		tmpl, err := template.New("secret").Parse(clusterSecretTemplate)
		if err != nil {
			return fmt.Errorf("failed to parse template: %w", err)
		}
		var secretManifest bytes.Buffer
		err = tmpl.Execute(&secretManifest, param)
		if err != nil {
			fmt.Println("Error creating Secret manifest:", err)
			continue
		}
		clusterSecrets[secretName] = secretManifest.String()
	}
	fmt.Printf("Reconciling Cluster Secrets: %v\n", clusterSecrets)

	// Record presence before any Kubernetes call: if a call below fails, this
	// listing's evidence that these memberships exist must still end their
	// absence streaks.
	c.pruneGuard.Observe(clusterSecrets)

	// Create a Kubernetes clientset to apply resources.
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("failed to get in cluster config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create Kubernetes clientset: %w", err)
	}

	// Apply the Secret to the cluster.
	err = applySecrets(ctx, clientset, clusterSecrets)
	if err != nil {
		return fmt.Errorf("failed to apply secret: %w", err)
	}

	// Prune cluster secrets that are no longer existing in the Fleet.
	return c.pruneSecrets(ctx, clientset, clusterSecrets)
}

func applySecrets(ctx context.Context, clientset kubernetes.Interface, clusterSecrets map[string]string) error {
	secretsClient := clientset.CoreV1().Secrets("argocd")
	for _, manifest := range clusterSecrets {
		secret, err := secretFromManifest(manifest)
		if err != nil {
			return fmt.Errorf("error converting manifest %q to a k8s secret: %v", manifest, err)
		}
		_, err = secretsClient.Create(ctx, secret, metav1.CreateOptions{})
		if err != nil {
			// Check if "already exists", then update.
			if !errors.IsAlreadyExists(err) {
				return fmt.Errorf("error creating secret: %v", err)
			}
			_, err = secretsClient.Update(ctx, secret, metav1.UpdateOptions{})
			if err != nil {
				return fmt.Errorf("error updating secret: %v", err)
			}
		}
	}
	fmt.Println("Successfully applied Secrets.")
	return nil
}

func (c *FleetSync) pruneSecrets(ctx context.Context, clientset kubernetes.Interface, clusterSecrets map[string]string) error {
	secretsClient := clientset.CoreV1().Secrets("argocd")
	listOptions := metav1.ListOptions{
		LabelSelector: "argocd.argoproj.io/secret-type=cluster",
	}

	existingSecrets, err := secretsClient.List(ctx, listOptions)
	if err != nil {
		return fmt.Errorf("failed to list secrets: %w", err)
	}

	var managed []string
	for _, secret := range existingSecrets.Items {
		// Skip secrets that are not managed by the fleet plugin.
		if secret.Annotations[managedByAnnotation] != "true" {
			continue
		}
		managed = append(managed, secret.Name)
	}

	for _, name := range c.pruneGuard.SecretsToPrune(managed, clusterSecrets, c.listedMemberships) {
		// Secret has been absent from every listing for the grace period, delete it.
		fmt.Printf("Pruning cluster secret %s: membership absent for %d consecutive listings\n", name, c.pruneGuard.GraceCycles)
		err := secretsClient.Delete(ctx, name, metav1.DeleteOptions{})
		if err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("failed to delete secret: %w", err)
		}
		c.pruneGuard.Forget(name)
	}

	fmt.Println("Successfully pruned Secrets.")
	return nil
}

// PruneGuard decides which fleet-managed cluster Secrets may be deleted.
//
// Deleting a cluster Secret makes every ApplicationSet cluster generator drop
// that cluster, which deletes the generated Applications. A Secret is therefore
// only deleted when:
//   - the listing holds at least MinMemberships memberships, and
//   - its membership has been absent from GraceCycles consecutive listings.
//
// A listing whose ListMemberships count is below MinMemberships never prunes
// and never advances a counter; it only resets the counters of memberships it
// contains.
// Listings that report unreachable locations never reach the guard: Refresh
// returns an error before reconciling.
type PruneGuard struct {
	MinMemberships int
	GraceCycles    int
	// Consecutive listings in which each managed Secret's membership was absent.
	missing map[string]int
}

// NewPruneGuard returns a guard. minMemberships < 1 is raised to 1, so an empty
// listing never prunes; graceCycles < 1 is raised to 1 (prune on first absence).
func NewPruneGuard(minMemberships, graceCycles int) *PruneGuard {
	if minMemberships < 1 {
		minMemberships = 1
	}
	if graceCycles < 1 {
		graceCycles = 1
	}
	return &PruneGuard{
		MinMemberships: minMemberships,
		GraceCycles:    graceCycles,
		missing:        make(map[string]int),
	}
}

// Observe ends the absence streak of every Secret in desired. It only clears
// counters, so it is safe to call before Kubernetes reconciliation.
func (g *PruneGuard) Observe(desired map[string]string) {
	for name := range desired {
		delete(g.missing, name)
	}
}

// SecretsToPrune records one listing and returns the managed Secrets that are
// due for deletion. managed holds the names of the fleet-managed cluster
// Secrets that exist; desired is keyed by the Secret names built from the
// current listing, binding-only memberships included. listedMemberships is
// the number of memberships ListMemberships returned, and is what
// MinMemberships gates on: binding-only memberships do not count.
func (g *PruneGuard) SecretsToPrune(managed []string, desired map[string]string, listedMemberships int) []string {
	// A membership present in this listing exists, so its absence streak ends
	// even when the listing is too small to prune from.
	g.Observe(desired)
	if listedMemberships < g.MinMemberships {
		fmt.Printf("Skipping prune: ListMemberships returned %d membership(s), below MIN_MEMBERSHIPS=%d\n", listedMemberships, g.MinMemberships)
		return nil
	}

	next := make(map[string]int, len(managed))
	var due []string
	for _, name := range managed {
		if _, ok := desired[name]; ok {
			continue
		}
		count := g.missing[name] + 1
		next[name] = count
		if count >= g.GraceCycles {
			due = append(due, name)
		} else {
			fmt.Printf("Cluster secret %s: membership absent %d/%d listings, not pruning yet\n", name, count, g.GraceCycles)
		}
	}
	// Secrets present again, or deleted out of band, drop out of the map here.
	g.missing = next
	sort.Strings(due)
	return due
}

// Forget clears the absence counter of a Secret after it is deleted.
func (g *PruneGuard) Forget(name string) {
	delete(g.missing, name)
}

// errIfUnreachable fails a listing that GKE Hub could not complete. A
// locations/- list omits every resource in an unreachable location without
// returning an error, which would read as those memberships being removed.
func errIfUnreachable(api string, unreachable []string) error {
	if len(unreachable) > 0 {
		return fmt.Errorf("fleet API %s reported unreachable location(s): %v; halting reconcile to prevent unintended deletions", api, unreachable)
	}
	return nil
}

func secretFromManifest(manifest string) (*corev1.Secret, error) {
	// Universal deserializer can handle various Kubernetes object formats
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("error adding to scheme: %v", err)
	}

	decode := serializer.NewCodecFactory(scheme).UniversalDeserializer().Decode
	obj, _, err := decode([]byte(manifest), nil, nil)
	if err != nil {
		return nil, fmt.Errorf("error decoding manifest %q: %v", manifest, err)
	}
	// Type assertion to ensure it's a corev1.Secret
	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return nil, fmt.Errorf("decoded object is not of type Secret")
	}
	return secret, nil
}

// listMemberships fetches the memberships under a given parent.
func (c *FleetSync) listMemberships(ctx context.Context, project string) ([]*fleet.Membership, error) {
	var ret []*fleet.Membership
	parent := fmt.Sprintf("projects/%s/locations/-", project)
	call := c.svc.Projects.Locations.Memberships.List(parent)
	err := call.Pages(ctx, func(resp *fleet.ListMembershipsResponse) error {
		if err := errIfUnreachable("ListMemberships", resp.Unreachable); err != nil {
			return err
		}
		ret = append(ret, resp.Resources...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ret, nil
}

// listScopes fetches the scopes under a given parent.
func (c *FleetSync) listScopes(ctx context.Context, project string) ([]*fleet.Scope, error) {
	var ret []*fleet.Scope
	parent := fmt.Sprintf("projects/%s/locations/global", project)
	call := c.svc.Projects.Locations.Scopes.List(parent)
	err := call.Pages(ctx, func(resp *fleet.ListScopesResponse) error {
		ret = append(ret, resp.Scopes...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ret, nil
}

// listMembershipBindings fetches the membership bindings under a given parent.
func (c *FleetSync) listMembershipBindings(ctx context.Context, project string) ([]*fleet.MembershipBinding, error) {
	var ret []*fleet.MembershipBinding
	parent := fmt.Sprintf("projects/%s/locations/-/memberships/-", project)
	call := c.svc.Projects.Locations.Memberships.Bindings.List(parent)
	err := call.Pages(ctx, func(resp *fleet.ListMembershipBindingsResponse) error {
		if err := errIfUnreachable("ListMembershipBindings", resp.Unreachable); err != nil {
			return err
		}
		ret = append(ret, resp.MembershipBindings...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ret, nil
}
