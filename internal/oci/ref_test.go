package oci

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"runtime"
	"strings"
	"testing"
)

func TestParseReference(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)

	cases := []struct {
		raw        string
		insecure   bool
		canonical  string
		registry   string
		repository string
		tag        string
		digest     string
		isDigest   bool
	}{
		{
			raw:        "alpine",
			canonical:  "index.docker.io/library/alpine:latest",
			registry:   "index.docker.io",
			repository: "library/alpine",
			tag:        "latest",
		},
		{
			raw:        "library/alpine:3.20",
			canonical:  "index.docker.io/library/alpine:3.20",
			registry:   "index.docker.io",
			repository: "library/alpine",
			tag:        "3.20",
		},
		{
			raw:        "ghcr.io/org/app:v1.2.3",
			canonical:  "ghcr.io/org/app:v1.2.3",
			registry:   "ghcr.io",
			repository: "org/app",
			tag:        "v1.2.3",
		},
		{
			raw:        "localhost:5000/repo/img:tag1",
			insecure:   true,
			canonical:  "localhost:5000/repo/img:tag1",
			registry:   "localhost:5000",
			repository: "repo/img",
			tag:        "tag1",
		},
		{
			raw:        "localhost:5000/img@" + digest,
			insecure:   true,
			canonical:  "localhost:5000/img@" + digest,
			registry:   "localhost:5000",
			repository: "img",
			digest:     digest,
			isDigest:   true,
		},
		{
			raw:        "registry.example.com/app:v1@" + digest,
			insecure:   true,
			canonical:  "registry.example.com/app@" + digest,
			registry:   "registry.example.com",
			repository: "app",
			digest:     digest,
			isDigest:   true,
		},
	}

	for _, tc := range cases {
		got, err := ParseReference(tc.raw, tc.insecure)
		if err != nil {
			t.Fatalf("ParseReference(%q, %v) unexpected error = %v", tc.raw, tc.insecure, err)
		}
		if got.Raw != tc.raw ||
			got.Canonical != tc.canonical ||
			got.Registry != tc.registry ||
			got.Repository != tc.repository ||
			got.Tag != tc.tag ||
			got.Digest != tc.digest ||
			got.IsDigest != tc.isDigest {
			t.Fatalf("ParseReference(%q) = %+v, want canonical=%q registry=%q repo=%q tag=%q digest=%q isDigest=%v",
				tc.raw, got, tc.canonical, tc.registry, tc.repository, tc.tag, tc.digest, tc.isDigest)
		}
		if tc.insecure && got.ref.Context().Registry.Scheme() != "http" {
			t.Fatalf("ParseReference(%q, true) scheme = %q, want http", tc.raw, got.ref.Context().Registry.Scheme())
		}
	}

	secureRef, err := ParseReference("registry.example.com/app:v1", false)
	if err != nil {
		t.Fatalf("ParseReference secure error = %v", err)
	}
	if secureRef.ref.Context().Registry.Scheme() != "https" {
		t.Fatalf("secure scheme = %q, want https", secureRef.ref.Context().Registry.Scheme())
	}

	invalidCases := []string{
		"",
		"   ",
		" alpine",
		"alpine ",
		"http://localhost:5000/alpine:latest",
		"https://ghcr.io/org/app:v1",
		"UPPERCASE/repo:tag",
		"alpine:bad:tag",
		"alpine@sha256:short",
		"alpine@md5:" + strings.Repeat("a", 32),
		"alpine\x00:latest",
		"alpine\xff:latest",
	}
	for _, raw := range invalidCases {
		if _, err := ParseReference(raw, false); !errors.Is(err, ErrInvalidReference) {
			t.Fatalf("ParseReference(%q) error = %v, want ErrInvalidReference", raw, err)
		}
	}
}

func TestDefaultAndNormalizePlatform(t *testing.T) {
	dp := DefaultPlatform()
	if dp.OS != "linux" {
		t.Fatalf("DefaultPlatform().OS = %q, want linux", dp.OS)
	}
	wantArch, _ := normalizeArchVariant(runtime.GOARCH, "")
	if dp.Architecture != wantArch {
		t.Fatalf("DefaultPlatform().Architecture = %q, want %q", dp.Architecture, wantArch)
	}
	if dp.Architecture == "arm64" && dp.Variant != "" {
		t.Fatalf("DefaultPlatform().Variant = %q, want empty for arm64", dp.Variant)
	}

	fallback := Platform{OS: "linux", Architecture: "amd64"}
	cases := []struct {
		in   Platform
		want Platform
	}{
		{
			in:   Platform{},
			want: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			in:   Platform{OS: "LINUX", Architecture: "AMD64"},
			want: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			in:   Platform{OS: "linux", Architecture: "aarch64", Variant: "v8"},
			want: Platform{OS: "linux", Architecture: "arm64", Variant: ""},
		},
		{
			in:   Platform{OS: "linux", Architecture: "arm64", Variant: "V8"},
			want: Platform{OS: "linux", Architecture: "arm64", Variant: ""},
		},
		{
			in:   Platform{Architecture: "x86_64"},
			want: Platform{OS: "linux", Architecture: "amd64"},
		},
		{
			in:   Platform{OS: "linux", Architecture: "armhf"},
			want: Platform{OS: "linux", Architecture: "arm", Variant: "v7"},
		},
		{
			in:   Platform{OS: "linux", Architecture: "arm", Variant: "v7"},
			want: Platform{OS: "linux", Architecture: "arm", Variant: "v7"},
		},
		{
			in:   Platform{OS: "linux", Architecture: "i386"},
			want: Platform{OS: "linux", Architecture: "386"},
		},
	}

	for _, tc := range cases {
		got, err := NormalizePlatform(tc.in, fallback)
		if err != nil {
			t.Fatalf("NormalizePlatform(%+v) unexpected error = %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizePlatform(%+v) = %+v, want %+v", tc.in, got, tc.want)
		}
	}

	invalidCases := []Platform{
		{OS: "linux/bad", Architecture: "amd64"},
		{OS: "linux", Architecture: "amd 64"},
		{OS: "linux", Architecture: "amd64", Variant: "v\x008"},
		{OS: "linux\xff", Architecture: "amd64"},
	}
	for _, p := range invalidCases {
		if _, err := NormalizePlatform(p, fallback); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NormalizePlatform(%+v) error = %v, want ErrInvalidInput", p, err)
		}
	}
}

func TestValidateDigest(t *testing.T) {
	valid := "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if err := ValidateDigest(valid); err != nil {
		t.Fatalf("ValidateDigest(%q) unexpected error = %v", valid, err)
	}
	if valid != EmptyChainID {
		t.Fatalf("EmptyChainID = %q, want %q", EmptyChainID, valid)
	}

	emptySum := sha256.Sum256(nil)
	if EmptyChainID != "sha256:"+hex.EncodeToString(emptySum[:]) {
		t.Fatalf("EmptyChainID does not match sha256 of empty bytes")
	}

	invalidCases := []string{
		"",
		"sha256:",
		"sha256:" + strings.Repeat("a", 63),
		"sha256:" + strings.Repeat("a", 65),
		"sha256:" + strings.Repeat("A", 64),
		"sha256:" + strings.Repeat("g", 64),
		"sha512:" + strings.Repeat("a", 128),
		strings.Repeat("a", 64),
	}
	for _, d := range invalidCases {
		if err := ValidateDigest(d); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateDigest(%q) error = %v, want ErrInvalidInput", d, err)
		}
	}
}

func TestComputeChainID(t *testing.T) {
	diff0 := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	diff1 := "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	diff2 := "sha256:3333333333333333333333333333333333333333333333333333333333333333"

	c0 := ComputeChainID("", diff0)
	if c0 != diff0 {
		t.Fatalf("ComputeChainID(\"\", diff0) = %q, want %q", c0, diff0)
	}

	s1 := sha256.Sum256([]byte(c0 + " " + diff1))
	wantC1 := "sha256:" + hex.EncodeToString(s1[:])
	c1 := ComputeChainID(c0, diff1)
	if c1 != wantC1 {
		t.Fatalf("ComputeChainID(c0, diff1) = %q, want %q", c1, wantC1)
	}

	s2 := sha256.Sum256([]byte(c1 + " " + diff2))
	wantC2 := "sha256:" + hex.EncodeToString(s2[:])
	c2 := ComputeChainID(c1, diff2)
	if c2 != wantC2 {
		t.Fatalf("ComputeChainID(c1, diff2) = %q, want %q", c2, wantC2)
	}
}
