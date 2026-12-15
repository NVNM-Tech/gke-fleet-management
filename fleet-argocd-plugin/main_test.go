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

package main

import "testing"

const testEnvName = "FLEET_SYNC_TEST_PARSE_INT_ENV"

func TestParseIntEnvUnsetUsesDefault(t *testing.T) {
	v, err := parseIntEnv(testEnvName, 7)
	if err != nil || v != 7 {
		t.Fatalf("unset: got (%d, %v), want (7, nil)", v, err)
	}
}

func TestParseIntEnvValid(t *testing.T) {
	t.Setenv(testEnvName, "4")
	v, err := parseIntEnv(testEnvName, 7)
	if err != nil || v != 4 {
		t.Fatalf("\"4\": got (%d, %v), want (4, nil)", v, err)
	}
}

// Copilot review on PR #2: a set-but-empty ConfigMap entry must fail, not
// silently select the default.
func TestParseIntEnvRejectsEmptyAndNonInteger(t *testing.T) {
	for _, raw := range []string{"", "four", " 4"} {
		t.Setenv(testEnvName, raw)
		if v, err := parseIntEnv(testEnvName, 7); err == nil {
			t.Fatalf("%q: got (%d, nil), want an error", raw, v)
		}
	}
}
