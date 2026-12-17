package oci

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"runtime"
	"strings"
	"unicode/utf8"

	"github.com/google/go-containerregistry/pkg/name"
)

const (
	EmptyChainID = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	digestPrefix = "sha256:"
	digestLength = len(digestPrefix) + 64
)

type Platform struct {
	OS           string
	Architecture string
	Variant      string
}

func (p Platform) String() string {
	if p.Variant != "" {
		return p.OS + "/" + p.Architecture + "/" + p.Variant
	}
	if p.OS == "" && p.Architecture == "" {
		return ""
	}
	return p.OS + "/" + p.Architecture
}

func (p Platform) isZero() bool {
	return p.OS == "" && p.Architecture == "" && p.Variant == ""
}

func DefaultPlatform() Platform {
	arch, variant := normalizeArchVariant(runtime.GOARCH, "")
	return Platform{
		OS:           "linux",
		Architecture: arch,
		Variant:      variant,
	}
}

func NormalizePlatform(p Platform, fallback Platform) (Platform, error) {
	if !utf8.ValidString(p.OS) || !utf8.ValidString(p.Architecture) || !utf8.ValidString(p.Variant) {
		return Platform{}, fmt.Errorf("%w: platform contains invalid UTF-8", ErrInvalidInput)
	}
	if !utf8.ValidString(fallback.OS) || !utf8.ValidString(fallback.Architecture) || !utf8.ValidString(fallback.Variant) {
		return Platform{}, fmt.Errorf("%w: fallback platform contains invalid UTF-8", ErrInvalidInput)
	}
	if fallback.isZero() {
		fallback = DefaultPlatform()
	}

	osName := strings.ToLower(strings.TrimSpace(p.OS))
	arch := strings.ToLower(strings.TrimSpace(p.Architecture))
	variant := strings.ToLower(strings.TrimSpace(p.Variant))

	if osName == "" && arch == "" && variant == "" {
		osName = strings.ToLower(strings.TrimSpace(fallback.OS))
		arch = strings.ToLower(strings.TrimSpace(fallback.Architecture))
		variant = strings.ToLower(strings.TrimSpace(fallback.Variant))
	} else {
		if osName == "" {
			osName = strings.ToLower(strings.TrimSpace(fallback.OS))
			if osName == "" {
				osName = "linux"
			}
		}
		if arch == "" {
			arch = strings.ToLower(strings.TrimSpace(fallback.Architecture))
			if arch == "" {
				arch = DefaultPlatform().Architecture
			}
		}
	}

	arch, variant = normalizeArchVariant(arch, variant)

	if err := validatePlatformPart("os", osName, true); err != nil {
		return Platform{}, err
	}
	if err := validatePlatformPart("architecture", arch, true); err != nil {
		return Platform{}, err
	}
	if err := validatePlatformPart("variant", variant, false); err != nil {
		return Platform{}, err
	}

	return Platform{
		OS:           osName,
		Architecture: arch,
		Variant:      variant,
	}, nil
}

func normalizeArchVariant(arch, variant string) (string, string) {
	switch arch {
	case "x86_64", "amd64":
		return "amd64", variant
	case "aarch64", "arm64":
		if variant == "v8" {
			variant = ""
		}
		return "arm64", variant
	case "armhf":
		if variant == "" {
			variant = "v7"
		}
		return "arm", variant
	case "armel":
		if variant == "" {
			variant = "v6"
		}
		return "arm", variant
	case "i386":
		return "386", variant
	default:
		return arch, variant
	}
}

func validatePlatformPart(field, value string, required bool) error {
	if value == "" {
		if required {
			return fmt.Errorf("%w: platform %s must not be empty", ErrInvalidInput, field)
		}
		return nil
	}
	if !utf8.ValidString(value) {
		return fmt.Errorf("%w: platform %s is not valid UTF-8", ErrInvalidInput, field)
	}
	if strings.ContainsAny(value, "/ \t\r\n\x00") {
		return fmt.Errorf("%w: platform %s contains invalid characters", ErrInvalidInput, field)
	}
	return nil
}

type ParsedRef struct {
	Raw        string
	Canonical  string
	Registry   string
	Repository string
	Tag        string
	Digest     string
	IsDigest   bool
	ref        name.Reference
}

func ParseReference(raw string, insecure bool) (ParsedRef, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed != raw {
		return ParsedRef{}, fmt.Errorf("%w: reference must not be empty or have surrounding whitespace", ErrInvalidReference)
	}
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return ParsedRef{}, fmt.Errorf("%w: reference contains invalid characters", ErrInvalidReference)
	}

	var opts []name.Option
	if insecure {
		opts = append(opts, name.Insecure)
	}
	parsed, err := name.ParseReference(raw, opts...)
	if err != nil {
		return ParsedRef{}, fmt.Errorf("%w: %v", ErrInvalidReference, err)
	}

	out := ParsedRef{
		Raw:        raw,
		Canonical:  parsed.Name(),
		Registry:   parsed.Context().RegistryStr(),
		Repository: parsed.Context().RepositoryStr(),
		ref:        parsed,
	}

	if d, ok := parsed.(name.Digest); ok {
		digest := d.DigestStr()
		if err := ValidateDigest(digest); err != nil {
			return ParsedRef{}, fmt.Errorf("%w: %v", ErrInvalidReference, err)
		}
		out.IsDigest = true
		out.Digest = digest
	} else {
		out.Tag = parsed.Identifier()
	}

	return out, nil
}

func ValidateDigest(d string) error {
	if len(d) != digestLength || !strings.HasPrefix(d, digestPrefix) {
		return fmt.Errorf("%w: invalid sha256 digest %q", ErrInvalidInput, d)
	}
	hexPart := d[len(digestPrefix):]
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("%w: invalid sha256 digest %q", ErrInvalidInput, d)
		}
	}
	return nil
}

func ComputeChainID(parentChainID, diffID string) string {
	if parentChainID == "" {
		return diffID
	}
	sum := sha256.Sum256([]byte(parentChainID + " " + diffID))
	return digestPrefix + hex.EncodeToString(sum[:])
}
