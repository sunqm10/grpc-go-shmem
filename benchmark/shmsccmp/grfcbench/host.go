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
	"bufio"
	"os"
	"os/exec"
	"runtime"
	"strings"
)

// gitCommit returns the 40-character HEAD sha the measurement was taken at.
// The gRFC cites a specific snapshot, so this is pinned into every document.
func gitCommit() string {
	out, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// gitDirty reports whether the working tree had uncommitted changes.
func gitDirty() bool {
	return len(dirtyPaths()) > 0
}

// implDirty reports whether anything outside the benchmark harness was
// modified.
//
// This is the provenance claim that actually matters for the gRFC. The
// harness itself is necessarily new code that is not in the cited commit, so
// a bare dirty flag is true for any run and says nothing useful. What a
// reviewer needs to know is whether the code under measurement — the
// transports, and everything else they depend on — is exactly the cited
// snapshot. implDirty is false when it is.
func implDirty() bool {
	for _, p := range dirtyPaths() {
		if !strings.HasPrefix(p, "benchmark/") {
			return true
		}
	}
	return false
}

// dirtyPaths returns the repo-relative paths git reports as modified,
// added or untracked.
func dirtyPaths() []string {
	// Untracked files (run output, logs) do not make a tree dirty; any
	// modified or staged tracked file does.
	out, err := exec.Command("git", "status", "--porcelain", "--untracked-files=no").Output()
	if err != nil {
		return nil
	}
	var paths []string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimRight(line, "\r")
		if len(line) < 4 {
			continue
		}
		// Porcelain v1: two status columns, a space, then the path.
		p := strings.TrimSpace(line[3:])
		// Renames are reported as "old -> new"; the new path is what
		// exists in the working tree.
		if i := strings.Index(p, " -> "); i >= 0 {
			p = p[i+4:]
		}
		paths = append(paths, strings.Trim(p, `"`))
	}
	return paths
}

// detectHostKind classifies the machine the measurement ran on.
//
// This matters for the gRFC: shared-memory and unix-socket latencies are
// dominated by scheduler wake-up cost, which virtualisation changes
// materially. A number taken inside WSL2 or a cloud VM must not be read as
// a bare-metal number, so the classification travels with the data instead
// of living in a commit message someone will lose.
func detectHostKind() string {
	if runtime.GOOS == "linux" {
		if b, err := os.ReadFile("/proc/version"); err == nil {
			v := strings.ToLower(string(b))
			// WSL2 kernels identify themselves in the version banner.
			if strings.Contains(v, "microsoft") || strings.Contains(v, "wsl") {
				return "wsl2"
			}
		}
		if b, err := os.ReadFile("/sys/class/dmi/id/sys_vendor"); err == nil {
			s := strings.TrimSpace(string(b))
			switch {
			case strings.Contains(s, "Microsoft"):
				return "vm-hyperv"
			case strings.Contains(s, "VMware"), strings.Contains(s, "QEMU"),
				strings.Contains(s, "Xen"), strings.Contains(s, "Amazon"),
				strings.Contains(s, "Google"):
				return "vm"
			}
		}
		return "unknown"
	}
	if runtime.GOOS == "windows" {
		out, err := exec.Command("powershell", "-NoProfile", "-Command",
			"(Get-CimInstance Win32_ComputerSystem).Model").Output()
		if err == nil {
			s := strings.TrimSpace(string(out))
			if strings.Contains(s, "Virtual") || strings.Contains(s, "VMware") ||
				strings.Contains(s, "KVM") || strings.Contains(s, "Xen") {
				return "vm"
			}
			if s != "" {
				return "physical:" + strings.Join(strings.Fields(s), " ")
			}
		}
	}
	return "unknown"
}

// detectCPU returns a human-readable CPU model string.
func detectCPU() string {
	switch runtime.GOOS {
	case "linux":
		f, err := os.Open("/proc/cpuinfo")
		if err != nil {
			return ""
		}
		defer f.Close()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "model name") {
				if i := strings.Index(line, ":"); i >= 0 {
					return strings.TrimSpace(line[i+1:])
				}
			}
		}
	case "windows":
		// PowerShell is always present on supported Windows versions;
		// wmic has been removed from recent builds.
		out, err := exec.Command("powershell", "-NoProfile", "-Command",
			"(Get-CimInstance Win32_Processor).Name").Output()
		if err == nil {
			if s := strings.TrimSpace(string(out)); s != "" {
				return strings.Join(strings.Fields(s), " ")
			}
		}
	}
	return ""
}

// physicalCores returns the physical core count, falling back to the logical
// count when it cannot be determined. The contract reports cores and threads
// separately because SMT materially changes contention behaviour at the
// higher concurrency levels.
func physicalCores(logical int) int {
	switch runtime.GOOS {
	case "linux":
		out, err := exec.Command("sh", "-c",
			`lscpu -p=Core,Socket | grep -v '^#' | sort -u | wc -l`).Output()
		if err == nil {
			if n := atoiSafe(strings.TrimSpace(string(out))); n > 0 {
				return n
			}
		}
	case "windows":
		out, err := exec.Command("powershell", "-NoProfile", "-Command",
			"(Get-CimInstance Win32_Processor | Measure-Object -Property NumberOfCores -Sum).Sum").Output()
		if err == nil {
			if n := atoiSafe(strings.TrimSpace(string(out))); n > 0 {
				return n
			}
		}
	}
	return logical
}

func atoiSafe(s string) int {
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n
}
