//go:build ignore

// Run from the repository root with go run ./scripts/fast-release.go.
// The build constraint keeps this standalone command separate from release-manifest.go.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const nodeTags = "with_quic with_utls with_wireguard with_acme with_clash_api"

var (
	canonical  = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
	repository = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+$`)
	githubURL  = regexp.MustCompile(`(?i)^(?:https://github\.com/|git@github\.com:|ssh://git@github\.com/)([^/]+/[^/]+?)(?:\.git)?/?$`)
)

type release struct {
	version, repo, dir, sha              string
	dryRun, noDev, skipTests, allowDirty bool
}

func main() {
	var r release
	flag.StringVar(&r.version, "version", "", "fixed vMAJOR.MINOR.PATCH (default next UTC vYYYYMMDD.1.N)")
	flag.StringVar(&r.repo, "repo", "", "GitHub OWNER/REPO (default from origin)")
	flag.StringVar(&r.dir, "out-dir", "", "retain files in this directory (default temporary)")
	flag.BoolVar(&r.skipTests, "skip-tests", false, "skip targeted release tests")
	flag.BoolVar(&r.allowDirty, "allow-dirty", false, "allow uncommitted sources")
	flag.BoolVar(&r.noDev, "no-dev-sync", false, "do not update the mutable dev release")
	flag.BoolVar(&r.dryRun, "dry-run", false, "build and print publication plan offline")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := r.run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func output(name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	b, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return "", fmt.Errorf("%s: %w: %s%s", cmd, err, b, exit.Stderr)
		}
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// All network calls and tag mutations pass through this dry-run boundary.
func (r *release) remote(tool string, args ...string) (string, error) {
	if tool == "gh" {
		args = append(args, "--repo", r.repo)
	}
	if r.dryRun {
		fmt.Println("[dry-run]", tool, strings.Join(args, " "))
		return "", nil
	}
	return output(tool, args...)
}

func nextVersion(now time.Time, tags []string) string {
	prefix := "v" + now.UTC().Format("20060102") + ".1."
	maxPatch := big.NewInt(-1)
	for _, tag := range tags {
		if strings.HasPrefix(tag, prefix) && canonical.MatchString(tag) {
			patch, _ := new(big.Int).SetString(tag[len(prefix):], 10)
			if patch.Cmp(maxPatch) > 0 {
				maxPatch = patch
			}
		}
	}
	return prefix + maxPatch.Add(maxPatch, big.NewInt(1)).String()
}

// Compare canonical numeric parts without a machine-integer limit, like sort -V in CI.
func promote(version, latest string) bool {
	a, b := canonical.FindStringSubmatch(version), canonical.FindStringSubmatch(latest)
	if b == nil {
		return true
	}
	for i := 1; i <= 3; i++ {
		if len(a[i]) != len(b[i]) {
			return len(a[i]) > len(b[i])
		}
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return true
}

func (r *release) prepareTag(now time.Time, remote string) error {
	local, err := output("git", "tag", "--list", "v*")
	if err != nil {
		return err
	}
	localTags := strings.Fields(local)
	refs, err := r.remote("git", "ls-remote", "--tags", remote, "refs/tags/v*")
	if err != nil {
		return err
	}
	remoteTags := make(map[string]string)
	tags := slices.Clone(localTags)
	for line := range strings.Lines(refs) {
		sha, ref, ok := strings.Cut(strings.TrimSpace(line), "\trefs/tags/")
		if !ok {
			return fmt.Errorf("invalid git ls-remote line %q", line)
		}
		remoteTags[ref] = sha
		tags = append(tags, ref)
	}
	if r.version == "" {
		r.version = nextVersion(now, tags)
	}
	fmt.Printf("%s %s @ %s\n", r.repo, r.version, r.sha)
	localExists := slices.Contains(localTags, r.version)
	if localExists {
		commit, err := output("git", "rev-parse", "refs/tags/"+r.version+"^{commit}")
		if err != nil {
			return err
		}
		if commit != r.sha {
			return fmt.Errorf("local tag %s points to %s, expected %s", r.version, commit, r.sha)
		}
	}
	if commit := remoteTags[r.version]; commit != "" {
		if peeled := remoteTags[r.version+"^{}"]; peeled != "" {
			commit = peeled
		}
		if commit != r.sha {
			return fmt.Errorf("remote tag %s points to %s, expected %s", r.version, commit, r.sha)
		}
		if _, err := r.remote("gh", "release", "view", r.version, "--json", "tagName"); err == nil {
			return fmt.Errorf("release %s already exists, refusing to overwrite it", r.version)
		}
		return nil
	}
	if !localExists {
		if _, err := r.remote("git", "tag", r.version, r.sha); err != nil {
			return err
		}
	}
	_, err = r.remote("git", "push", remote, "refs/tags/"+r.version)
	return err
}

func (r *release) run() error {
	if r.version != "" && !canonical.MatchString(r.version) {
		return fmt.Errorf("expected canonical vMAJOR.MINOR.PATCH: %q", r.version)
	}
	if !r.allowDirty {
		status, err := output("git", "status", "--porcelain")
		if err != nil {
			return err
		}
		if status != "" {
			return errors.New("working tree is dirty (use --allow-dirty to override)")
		}
	}
	remote := "origin"
	url, err := output("git", "remote", "get-url", "--push", remote)
	origin := githubURL.FindStringSubmatch(url)
	if r.repo == "" {
		if err != nil || origin == nil {
			return errors.New("cannot infer GitHub repository from origin, specify --repo OWNER/REPO")
		}
		r.repo = origin[1]
	} else if origin == nil || !strings.EqualFold(origin[1], r.repo) {
		remote = "https://github.com/" + r.repo + ".git"
	}
	if !repository.MatchString(r.repo) || strings.HasSuffix(r.repo, "/.") || strings.HasSuffix(r.repo, "/..") {
		return fmt.Errorf("expected GitHub OWNER/REPO: %q", r.repo)
	}
	r.sha, err = output("git", "rev-parse", "HEAD")
	if err != nil {
		return err
	}
	short, err := output("git", "rev-parse", "--short", r.sha)
	if err != nil {
		return err
	}
	if !r.skipTests {
		if _, err := output("go", "test", "-count=1", "./scripts", "-run", "^Test(Manifest|ReleaseVersions)"); err != nil {
			return err
		}
		fmt.Println("Release checks passed")
	}
	if r.dir == "" {
		r.dir, err = os.MkdirTemp("", "mi-node-release-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(r.dir)
	} else {
		r.dir, err = filepath.Abs(r.dir)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(r.dir, 0755); err != nil {
			return err
		}
	}
	now := time.Now().UTC()
	if err := r.prepareTag(now, remote); err != nil {
		return err
	}
	files, err := r.build(short, now)
	if err != nil {
		return err
	}
	return r.publish(files)
}

func (r *release) build(short string, now time.Time) ([]string, error) {
	ldflags := fmt.Sprintf("-s -w -X main.version=%s -X main.buildTime=%s -X main.commit=%s", r.version, now.Format(time.RFC3339), short)
	start := time.Now()
	var wg sync.WaitGroup
	var files []string
	var failures [4]error
	for _, component := range []string{"mi-node", "xbctl"} {
		for _, arch := range []string{"amd64", "arm64"} {
			name := component + "-linux-" + arch
			path := filepath.Join(r.dir, name)
			i := len(files)
			files = append(files, path)
			wg.Go(func() {
				args := []string{"build", "-ldflags", ldflags}
				if component == "mi-node" {
					args = append(args, "-tags", nodeTags)
				}
				cmd := exec.Command("go", append(args, "-o", path, "./cmd/"+component)...)
				cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
				cmd.Stderr = os.Stderr
				fmt.Println("Building", name)
				if err := cmd.Run(); err != nil {
					failures[i] = fmt.Errorf("%s: %w", name, err)
				}
			})
		}
	}
	wg.Wait()
	if err := errors.Join(failures[:]...); err != nil {
		return nil, err
	}
	fmt.Printf("Four parallel builds finished in %s\n", time.Since(start).Round(time.Millisecond))
	manifest := filepath.Join(r.dir, "node-release.json")
	if _, err := output("go", "run", "./scripts/release-manifest.go", "--version", r.version, "--repository", r.repo, "--dir", r.dir, "--output", manifest); err != nil {
		return nil, err
	}
	fmt.Println("Generated", manifest)
	return append(files, manifest), nil
}

func (r *release) latest() (string, error) {
	latest, err := r.remote("gh", "release", "view", "--json", "tagName", "--jq", ".tagName")
	if err == nil {
		return latest, nil
	}
	// A failed lookup is safe only when no stable release has been published.
	published, listErr := r.remote("gh", "release", "list", "--limit", "1", "--exclude-drafts", "--exclude-pre-releases", "--json", "tagName", "--jq", ".[0].tagName // empty")
	if listErr != nil || published != "" {
		return "", fmt.Errorf("cannot establish latest release: %w", errors.Join(err, listErr))
	}
	return "", nil
}

func (r *release) publish(files []string) error {
	if _, err := r.remote("gh", "release", "create", r.version, "--verify-tag", "--target", r.sha, "--title", r.version, "--draft", "--generate-notes"); err != nil {
		return err
	}
	if _, err := r.remote("gh", append([]string{"release", "upload", r.version}, files...)...); err != nil {
		return err
	}
	latest, err := r.latest()
	if err != nil {
		return err
	}
	makeLatest := promote(r.version, latest)
	if r.dryRun {
		fmt.Println("[dry-run] Assuming no newer latest release. A newer version disables promotion and dev sync.")
	}
	if _, err := r.remote("gh", "release", "edit", r.version, "--draft=false", fmt.Sprint("--latest=", makeLatest)); err != nil {
		return err
	}
	if !r.dryRun {
		fmt.Printf("Published https://github.com/%s/releases/tag/%s (latest=%t)\n", r.repo, r.version, makeLatest)
	}
	if !makeLatest || r.noDev {
		return nil
	}
	return r.syncDev(files)
}

func (r *release) syncDev(files []string) error {
	latest, err := r.remote("gh", "release", "view", "--json", "tagName", "--jq", ".tagName")
	if err != nil {
		return err
	}
	if !r.dryRun && latest != r.version {
		fmt.Printf("Skipping dev sync: latest is %s\n", latest)
		return nil
	}
	data, err := r.remote("gh", "release", "view", r.version, "--json", "tagName,isDraft,isPrerelease,assets")
	if err != nil {
		return err
	}
	if !r.dryRun {
		var fixed struct {
			TagName               string
			IsDraft, IsPrerelease bool
			Assets                []struct {
				Name string
				Size int64
			}
		}
		if err := json.Unmarshal([]byte(data), &fixed); err != nil {
			return err
		}
		if fixed.TagName != r.version || fixed.IsDraft || fixed.IsPrerelease || len(fixed.Assets) != len(files) {
			return errors.New("fixed release incomplete or unpublished")
		}
		for _, file := range files {
			info, err := os.Stat(file)
			if err != nil {
				return err
			}
			found := false
			for _, asset := range fixed.Assets {
				if asset.Name == info.Name() && asset.Size == info.Size() {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("missing or mismatched fixed asset: %s", info.Name())
			}
		}
	}
	const title = "dev (mutable compatibility download)"
	if _, err := r.remote("gh", "release", "view", "dev"); err != nil || r.dryRun {
		if r.dryRun {
			fmt.Println("[dry-run] Create dev only if missing, otherwise preserve the historical tag.")
		}
		_, err = r.remote("gh", "release", "create", "dev", "--draft", "--target", r.sha, "--prerelease", "--latest=false", "--title", title, "--notes", "Synchronization in progress.")
		if err != nil {
			return err
		}
	}
	if _, err := r.remote("gh", append([]string{"release", "upload", "dev", "--clobber"}, files...)...); err != nil {
		return err
	}
	notes := fmt.Sprintf("Mutable compatibility download for legacy xbctl --version dev.\n\nSource fixed release: %s\nSource commit: %s\nhttps://github.com/%s/releases/tag/%s", r.version, r.sha, r.repo, r.version)
	_, err = r.remote("gh", "release", "edit", "dev", "--draft=false", "--prerelease", "--latest=false", "--title", title, "--notes", notes)
	return err
}
