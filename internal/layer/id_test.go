package layer_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/layer"
)

func TestConstants(t *testing.T) {
	if layer.RootIno != 1 {
		t.Fatalf("RootIno = %d, want 1", layer.RootIno)
	}
	if layer.MaxLayerIDLength != 128 {
		t.Fatalf("MaxLayerIDLength = %d, want 128", layer.MaxLayerIDLength)
	}
	if layer.MaxEntryNameLength != 255 {
		t.Fatalf("MaxEntryNameLength = %d, want 255", layer.MaxEntryNameLength)
	}
}

func TestGenerateLayerID(t *testing.T) {
	const count = 256
	seen := make(map[layer.LayerID]struct{}, count)

	for i := range count {
		id, err := layer.GenerateLayerID()
		if err != nil {
			t.Fatalf("GenerateLayerID() iteration %d error = %v", i, err)
		}
		if err := layer.ValidateLayerID(id); err != nil {
			t.Fatalf("generated id %q failed ValidateLayerID: %v", id, err)
		}

		parsed, err := uuid.Parse(string(id))
		if err != nil {
			t.Fatalf("generated id %q is not a valid UUID: %v", id, err)
		}
		if parsed.Version() != 7 {
			t.Fatalf("generated id %q UUID version = %d, want 7", id, parsed.Version())
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate generated id %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestValidateLayerID(t *testing.T) {
	validCases := []struct {
		name string
		id   layer.LayerID
	}{
		{name: "single_alpha", id: "a"},
		{name: "single_digit", id: "0"},
		{name: "single_underscore", id: "_"},
		{name: "single_hyphen", id: "-"},
		{name: "all_allowed_classes", id: "AZaz09._-"},
		{name: "uuid_v7", id: "0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"},
		{name: "triple_dot", id: "..."},
		{name: "leading_dot", id: ".hidden"},
		{name: "inner_double_dot", id: "foo..bar"},
		{name: "max_length_128", id: layer.LayerID(strings.Repeat("k", 128))},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := layer.ValidateLayerID(tc.id); err != nil {
				t.Fatalf("ValidateLayerID(%q) = %v, want nil", tc.id, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		id   layer.LayerID
	}{
		{name: "empty", id: ""},
		{name: "too_long_129", id: layer.LayerID(strings.Repeat("k", 129))},
		{name: "dot", id: "."},
		{name: "dot_dot", id: ".."},
		{name: "forward_slash", id: "a/b"},
		{name: "backslash", id: `a\b`},
		{name: "traversal", id: "../secret"},
		{name: "leading_slash", id: "/abs"},
		{name: "space", id: "foo bar"},
		{name: "tab", id: "foo\tbar"},
		{name: "newline", id: "foo\nbar"},
		{name: "null_byte", id: "foo\x00bar"},
		{name: "colon", id: "foo:bar"},
		{name: "at_sign", id: "foo@bar"},
		{name: "asterisk", id: "foo*bar"},
		{name: "non_ascii_utf8", id: "café"},
		{name: "cjk_utf8", id: "快照"},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := layer.ValidateLayerID(tc.id)
			if err == nil {
				t.Fatalf("ValidateLayerID(%q) = nil, want ErrInvalidInput", tc.id)
			}
			if !errors.Is(err, layer.ErrInvalidInput) {
				t.Fatalf("ValidateLayerID(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.id, err)
			}
		})
	}
}

func TestValidateEntryName(t *testing.T) {
	validCases := []struct {
		name  string
		entry string
	}{
		{name: "simple", entry: "hello.txt"},
		{name: "with_spaces", entry: "my file name.tar.gz"},
		{name: "hidden", entry: ".gitignore"},
		{name: "triple_dot", entry: "..."},
		{name: "inner_dots", entry: "a..b"},
		{name: "backslash", entry: `a\b`},
		{name: "utf8_cjk", entry: "文档说明.md"},
		{name: "utf8_emoji", entry: "bowl_🥣.bin"},
		{name: "max_ascii_255", entry: strings.Repeat("a", 255)},
		{name: "max_utf8_255_bytes", entry: strings.Repeat("中", 85)},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := layer.ValidateEntryName(tc.entry); err != nil {
				t.Fatalf("ValidateEntryName(%q) = %v, want nil", tc.entry, err)
			}
		})
	}

	invalidCases := []struct {
		name  string
		entry string
	}{
		{name: "empty", entry: ""},
		{name: "dot", entry: "."},
		{name: "dot_dot", entry: ".."},
		{name: "slash_only", entry: "/"},
		{name: "contains_slash", entry: "dir/file"},
		{name: "leading_slash", entry: "/file"},
		{name: "trailing_slash", entry: "file/"},
		{name: "null_only", entry: "\x00"},
		{name: "contains_null", entry: "abc\x00def"},
		{name: "too_long_ascii_256", entry: strings.Repeat("a", 256)},
		{name: "too_long_utf8_258_bytes", entry: strings.Repeat("中", 86)},
		{name: "invalid_utf8_ff", entry: string([]byte{0xff})},
		{name: "invalid_utf8_mid", entry: "abc" + string([]byte{0xc3, 0x28}) + "def"},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := layer.ValidateEntryName(tc.entry)
			if err == nil {
				t.Fatalf("ValidateEntryName(%q) = nil, want ErrInvalidInput", tc.entry)
			}
			if !errors.Is(err, layer.ErrInvalidInput) {
				t.Fatalf("ValidateEntryName(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.entry, err)
			}
			if len(tc.entry) > layer.MaxEntryNameLength {
				if !errors.Is(err, layer.ErrNameTooLong) {
					t.Fatalf("ValidateEntryName(%q) error = %v, want errors.Is(_, ErrNameTooLong)", tc.entry, err)
				}
			} else if errors.Is(err, layer.ErrNameTooLong) {
				t.Fatalf("ValidateEntryName(%q) error = %v, unexpected ErrNameTooLong", tc.entry, err)
			}
		})
	}
}

func TestValidateXattrName(t *testing.T) {
	validCases := []struct {
		name string
		attr string
	}{
		{name: "user_ns", attr: "user.comment"},
		{name: "security_ns", attr: "security.selinux"},
		{name: "with_slash", attr: "user.path/key"},
		{name: "dot", attr: "."},
		{name: "dot_dot", attr: ".."},
		{name: "utf8", attr: "user.标签"},
		{name: "long_name", attr: "user." + strings.Repeat("x", 300)},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := layer.ValidateXattrName(tc.attr); err != nil {
				t.Fatalf("ValidateXattrName(%q) = %v, want nil", tc.attr, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		attr string
	}{
		{name: "empty", attr: ""},
		{name: "null_only", attr: "\x00"},
		{name: "contains_null", attr: "user.foo\x00bar"},
		{name: "invalid_utf8", attr: "user." + string([]byte{0x80, 0xff})},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := layer.ValidateXattrName(tc.attr)
			if err == nil {
				t.Fatalf("ValidateXattrName(%q) = nil, want ErrInvalidInput", tc.attr)
			}
			if !errors.Is(err, layer.ErrInvalidInput) {
				t.Fatalf("ValidateXattrName(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.attr, err)
			}
		})
	}
}
