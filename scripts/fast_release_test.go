package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// The two standalone commands each define main. Exercise fast-release as a
// binary, with this test executable standing in for git, go and gh on PATH.
func init() {
	if scenario := os.Getenv("MI_NODE_RELEASE_TEST_SCENARIO"); scenario != "" {
		os.Exit(fakeFastTool(scenario, strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe"), os.Args[1:]))
	}
}

func fakeFastTool(scenario, tool string, args []string) int {
	cmd := strings.Join(args, " ")
	if tool == "go" && args[0] == "build" {
		out := args[slices.Index(args, "-o")+1]
		if scenario == "build-failure" && strings.HasSuffix(out, "xbctl-linux-amd64") {
			return 1
		}
		if scenario == "missing" && strings.HasSuffix(out, "mi-node-linux-arm64") {
			return 0
		}
		data := strings.Join([]string{os.Getenv("GOOS"), os.Getenv("GOARCH"), os.Getenv("CGO_ENABLED"), cmd}, " ")
		if err := os.WriteFile(out, []byte(data), 0644); err != nil {
			return 1
		}
		return 0
	}
	fmt.Fprintln(os.Stderr, "called", tool, cmd)
	switch tool {
	case "git":
		switch args[0] {
		case "remote":
			fmt.Println("git@github.com:owner/repo.git")
		case "status":
			if scenario == "dirty" {
				fmt.Println(" M example")
			}
		case "rev-parse":
			if args[1] == "--short" {
				fmt.Println(syncCommit[:7])
			} else {
				fmt.Println(syncCommit)
			}
		case "tag":
			if args[1] == "--list" {
				fmt.Printf("v%s.1.9\nv%s.1.01\n", os.Getenv("FAST_DATE"), os.Getenv("FAST_DATE"))
			}
		case "ls-remote":
			sha := syncCommit
			if scenario == "conflict" {
				sha = strings.Repeat("a", 40)
			}
			fmt.Println(sha + "\trefs/tags/v1.2.10")
		default:
			return 1 // No test may push, even to a fake remote.
		}
	case "go":
		if args[0] != "run" || args[1] != "./scripts/release-manifest.go" {
			return 1
		}
		if err := run(args[2:], noEnv, time.Time{}, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	case "gh":
		if !strings.HasSuffix(cmd, "--repo owner/repo") {
			return 1
		}
		if args[1] == "view" && args[2] == "v1.2.10" && slices.Contains(args, "tagName") {
			if scenario != "existing" {
				return 1
			}
			fmt.Println(`{"tagName":"v1.2.10"}`)
		} else if strings.HasPrefix(cmd, "release view --json") {
			switch scenario {
			case "older":
				fmt.Println("v1.2.11")
			case "lookup-failure":
				return 1
			default:
				if _, err := os.Stat("published"); err == nil {
					fmt.Println("v1.2.10")
				} else {
					fmt.Println("v1.2.9")
				}
			}
		} else if args[1] == "list" {
			fmt.Println("v1.2.11")
		} else if args[1] == "upload" {
			if scenario == "upload-failure" || (args[2] == "dev") != slices.Contains(args, "--clobber") {
				return 1
			}
			for _, name := range syncNames {
				if !slices.Contains(args, filepath.Join(os.Getenv("FAST_OUT"), name)) {
					return 1
				}
			}
		} else if args[1] == "edit" && args[2] != "dev" {
			if err := os.WriteFile("published", nil, 0644); err != nil {
				return 1
			}
		} else if args[1] == "view" && args[2] != "dev" {
			var assets []map[string]any
			for _, name := range syncNames {
				info, err := os.Stat(filepath.Join(os.Getenv("FAST_OUT"), name))
				if err != nil {
					return 1
				}
				assets = append(assets, map[string]any{"name": name, "size": info.Size()})
			}
			json.NewEncoder(os.Stdout).Encode(map[string]any{"tagName": args[2], "assets": assets})
		}
	default:
		return 1
	}
	if tool == "gh" || tool == "git" {
		f, err := os.OpenFile("calls", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return 1
		}
		fmt.Fprintln(f, tool, cmd)
		f.Close()
	}
	return 0
}

func TestFastRelease(t *testing.T) {
	bin := t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	cli := filepath.Join(bin, "fast-release"+ext)
	if out, err := exec.Command("go", "build", "-o", cli, "fast-release.go").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// Windows locks a running executable, including hard links, until exit.
	toolData, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"git", "gh", "go"} {
		if err := os.WriteFile(filepath.Join(bin, tool+ext), toolData, 0755); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, version, want, forbid string
		fail                        bool
	}{
		{"dry-run", "", "gh release upload dev --clobber", "gh release create v", false},
		{"invalid", "v1.02.3", "canonical", "git tag", true},
		{"dirty", "v1.2.10", "dirty", "git tag", true},
		{"conflict", "v1.2.10", "remote tag", "git push", true},
		{"existing", "v1.2.10", "already exists", "gh release create", true},
		{"build-failure", "v1.2.10", "xbctl-linux-amd64", "gh release create", true},
		{"missing", "v1.2.10", "mi-node-linux-arm64", "gh release create", true},
		{"upload-failure", "v1.2.10", "release upload", "gh release edit", true},
		{"lookup-failure", "v1.2.10", "cannot establish latest", "gh release edit", true},
		{"older", "v1.2.10", "latest=false", "gh release upload dev", false},
		{"no-dev", "v1.2.10", "latest=true", "gh release upload dev", false},
		{"promote", "v1.2.10", "gh release upload dev --clobber", "gh release edit dev --target", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dist := filepath.Join(dir, "release files")
			date := time.Now().UTC().Format("20060102")
			args := []string{"--skip-tests", "--out-dir", dist, "--version", tc.version}
			if tc.name == "dry-run" {
				args = append(args, "--dry-run")
			}
			if tc.name == "no-dev" {
				args = append(args, "--no-dev-sync")
			}
			cmd := exec.Command(cli, args...)
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "PATH="+bin, "MI_NODE_RELEASE_TEST_SCENARIO="+tc.name, "FAST_OUT="+dist, "FAST_DATE="+date, "GORACE=atexit_sleep_ms=0")
			out, err := cmd.CombinedOutput()
			calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
			if (err != nil) != tc.fail || !strings.Contains(string(out)+string(calls), tc.want) || strings.Contains(string(calls), tc.forbid) {
				t.Fatalf("result %v: %s\ncalls: %s", err, out, calls)
			}
			if tc.name != "dry-run" {
				return
			}
			if strings.Contains(string(calls), "gh ") || strings.Contains(string(calls), "git push") || strings.Contains(string(calls), "git tag v") {
				t.Fatalf("dry run mutated remote or local tag: %s", calls)
			}
			data, err := os.ReadFile(filepath.Join(dist, "node-release.json"))
			var m manifest
			if err != nil || json.Unmarshal(data, &m) != nil || m.Version != "v"+date+".1.10" || len(m.Artifacts) != 4 {
				t.Fatalf("wrong automatic version or manifest: %s %v", data, err)
			}
			for _, a := range m.Artifacts {
				data, err := os.ReadFile(filepath.Join(dist, a.Component+"-linux-"+a.Arch))
				if err != nil || !strings.HasPrefix(string(data), "linux "+a.Arch+" 0 build -ldflags -s -w -X main.version="+m.Version) || !strings.Contains(string(data), "-X main.commit="+syncCommit[:7]) || strings.Contains(string(data), "-tags with_quic with_utls with_wireguard with_acme with_clash_api") != (a.Component == "mi-node") {
					t.Fatalf("wrong build flags: %s %v", data, err)
				}
			}
		})
	}
}

func TestFastWorkflowYAML(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		Jobs map[string]struct {
			Needs []string
			Steps []struct{ ID, Run string }
		}
	}
	if err := yaml.Unmarshal(data, &workflow); err != nil {
		t.Fatal(err)
	}
	jobs := workflow.Jobs
	if _, found := jobs["version"]; found || len(jobs["build"].Needs)+len(jobs["test"].Needs) != 0 || !reflect.DeepEqual(jobs["release"].Needs, []string{"test", "build"}) || !reflect.DeepEqual(jobs["build-docker"].Needs, []string{"test", "build"}) {
		t.Fatal("wrong parallel build or release gates")
	}
	var resolve, publish string
	for _, step := range jobs["build"].Steps {
		if step.ID == "version" {
			resolve = step.Run
		}
	}
	if resolve == "" {
		t.Fatal("missing matrix version step")
	}
	for _, tc := range []struct{ refType, tag, want string }{
		{"branch", "", "v20261229.123.2"},
		{"tag", "v20261230.9.9", "v20261230.9.9"},
		{"tag", "v01.0.0", ""},
	} {
		t.Run("version-"+tc.refType+tc.tag, func(t *testing.T) {
			h := newSyncHarness(t)
			h.env["GITHUB_REF_TYPE"] = tc.refType
			h.env["TAG_VERSION"] = tc.tag
			h.env["GITHUB_RUN_ID"] = "123"
			h.env["GITHUB_RUN_ATTEMPT"] = "2"
			out, err := h.command("bash", "-c", `gh() { echo 2026-12-29T23:59:59Z; }`+"\n"+resolve)
			if (err == nil) != (tc.want != "") || (err == nil && string(h.read(t, "output")) != "version="+tc.want+"\n") {
				t.Fatalf("unexpected version result %v: %s", err, out)
			}
		})
	}
	for _, step := range jobs["release"].Steps {
		if step.ID == "publish" {
			publish = step.Run
		}
	}
	if publish == "" {
		t.Fatal("missing publish step")
	}
	for _, scenario := range []string{"complete", "conflict", "incomplete", "draft"} {
		t.Run(scenario, func(t *testing.T) {
			h := newSyncHarness(t)
			h.env["GITHUB_REF_TYPE"] = "tag"
			mutateSyncJSON(t, h, "fixed.json", func(m map[string]any) {
				switch scenario {
				case "conflict":
					m["targetCommitish"] = strings.Repeat("a", 40)
				case "incomplete":
					m["assets"] = m["assets"].([]any)[:4]
				case "draft":
					m["isDraft"] = true
				}
			})
			out, err := h.command("bash", "-c", publish)
			if (err == nil) != (scenario == "complete") || (err == nil && string(h.read(t, "output")) != "promoted=false\n") {
				t.Fatalf("unexpected duplicate handling %v: %s", err, out)
			}
			if calls := h.calls(t); len(calls) != 1 || calls[0][1] != "view" {
				t.Fatalf("unexpected mutation: %q", calls)
			}
		})
	}
}
