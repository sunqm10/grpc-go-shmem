/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
)

//go:embed shm_profiles.json
var profilesJSON []byte

// preset is one entry of shm_profiles.json.
type preset struct {
	Name           string            `json:"name"`
	Env            map[string]string `json:"env"`
	InSHMH2Profile bool              `json:"in_shm_h2_profile"`
	Description    string            `json:"description"`
	Concurrency    []int             `json:"concurrency,omitempty"`
	Payloads       []int             `json:"payloads,omitempty"`
	OS             []string          `json:"os,omitempty"`
}

func loadPresets() (map[string]preset, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(profilesJSON, &raw); err != nil {
		return nil, err
	}
	out := map[string]preset{}
	for k, v := range raw {
		if strings.HasPrefix(k, "_") {
			continue
		}
		var p preset
		if err := json.Unmarshal(v, &p); err != nil {
			return nil, fmt.Errorf("preset %s: %w", k, err)
		}
		p.Name = k
		if p.Env == nil {
			p.Env = map[string]string{}
		}
		out[k] = p
	}
	return out, nil
}

func presetByName(name string) (preset, error) {
	all, err := loadPresets()
	if err != nil {
		return preset{}, err
	}
	p, ok := all[name]
	if !ok {
		var names []string
		for n := range all {
			names = append(names, n)
		}
		sort.Strings(names)
		return preset{}, fmt.Errorf("unknown SHM profile %q (known: %s)", name, strings.Join(names, ", "))
	}
	return p, nil
}

// checkEnv enforces that the process environment carries exactly the
// preset's SHM_* variables with the preset's values: nothing missing,
// nothing extra, nothing different.
func (p preset) checkEnv() error {
	have := map[string]string{}
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "SHM_") {
			continue
		}
		k, v, _ := strings.Cut(kv, "=")
		have[k] = v
	}
	var problems []string
	for k, v := range have {
		want, ok := p.Env[k]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("%s=%s is not part of SHM profile %q", k, v, p.Name))
		case want != v:
			problems = append(problems, fmt.Sprintf("%s=%s, but SHM profile %q sets %s", k, v, p.Name, want))
		}
	}
	for k, want := range p.Env {
		if _, ok := have[k]; !ok {
			problems = append(problems, fmt.Sprintf("SHM profile %q needs %s=%s", p.Name, k, want))
		}
	}
	sort.Strings(problems)
	if len(problems) > 0 {
		return fmt.Errorf("refusing to run: %s", strings.Join(problems, "; "))
	}
	return nil
}

// checkApplied verifies that the transport itself applied the preset (the
// plugin reports what it read and applied), so a typo or an unrecognised
// variable cannot pass silently.
func (p preset) checkApplied() error {
	s := shmSettings()
	if len(s.EnvErrors) > 0 {
		return fmt.Errorf("SHM transport rejected environment: %s", strings.Join(s.EnvErrors, "; "))
	}
	for k := range p.Env {
		if _, ok := s.AppliedEnv[k]; !ok {
			return fmt.Errorf("SHM transport did not apply %s (recognised: %v)", k, s.RecognisedEnv)
		}
	}
	if s.InSHMH2Profile != p.InSHMH2Profile {
		return fmt.Errorf("SHM profile %q declares in_shm_h2_profile=%v but the transport reports %v (%v)",
			p.Name, p.InSHMH2Profile, s.InSHMH2Profile, s.OutOfProfileReasons)
	}
	return nil
}

// record is the shm_profile object written into results files.
func (p preset) record() map[string]any {
	return map[string]any{
		"name":              p.Name,
		"env":               p.Env,
		"in_shm_h2_profile": p.InSHMH2Profile,
		"description":       p.Description,
	}
}
