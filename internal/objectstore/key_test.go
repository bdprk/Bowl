package objectstore_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/objectstore"
)

func TestGenerateObjectKey(t *testing.T) {
	const count = 256
	seen := make(map[objectstore.ObjectKey]struct{}, count)

	for i := range count {
		key, err := objectstore.GenerateObjectKey()
		if err != nil {
			t.Fatalf("GenerateObjectKey() iteration %d error = %v", i, err)
		}
		if err := objectstore.ValidateKey(key); err != nil {
			t.Fatalf("generated key %q failed ValidateKey: %v", key, err)
		}

		parsed, err := uuid.Parse(string(key))
		if err != nil {
			t.Fatalf("generated key %q is not a valid UUID: %v", key, err)
		}
		if parsed.Version() != 7 {
			t.Fatalf("generated key %q UUID version = %d, want 7", key, parsed.Version())
		}
		if _, dup := seen[key]; dup {
			t.Fatalf("duplicate generated key %q", key)
		}
		seen[key] = struct{}{}
	}
}

func TestValidateKey(t *testing.T) {
	validCases := []struct {
		name string
		key  objectstore.ObjectKey
	}{
		{name: "single_alpha", key: "a"},
		{name: "single_digit", key: "0"},
		{name: "single_underscore", key: "_"},
		{name: "single_hyphen", key: "-"},
		{name: "all_allowed_classes", key: "AZaz09._-"},
		{name: "uuid_like", key: "0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a"},
		{name: "triple_dot", key: "..."},
		{name: "leading_dot", key: ".hidden"},
		{name: "inner_double_dot", key: "foo..bar"},
		{name: "max_length_128", key: objectstore.ObjectKey(strings.Repeat("k", 128))},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := objectstore.ValidateKey(tc.key); err != nil {
				t.Fatalf("ValidateKey(%q) = %v, want nil", tc.key, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		key  objectstore.ObjectKey
	}{
		{name: "empty", key: ""},
		{name: "too_long_129", key: objectstore.ObjectKey(strings.Repeat("k", 129))},
		{name: "dot", key: "."},
		{name: "dot_dot", key: ".."},
		{name: "forward_slash", key: "a/b"},
		{name: "backslash", key: `a\b`},
		{name: "traversal", key: "../secret"},
		{name: "leading_slash", key: "/abs"},
		{name: "space", key: "foo bar"},
		{name: "tab", key: "foo\tbar"},
		{name: "newline", key: "foo\nbar"},
		{name: "null_byte", key: "foo\x00bar"},
		{name: "colon", key: "foo:bar"},
		{name: "at_sign", key: "foo@bar"},
		{name: "asterisk", key: "foo*bar"},
		{name: "non_ascii_utf8", key: "café"},
		{name: "cjk_utf8", key: "对象"},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			err := objectstore.ValidateKey(tc.key)
			if err == nil {
				t.Fatalf("ValidateKey(%q) = nil, want ErrInvalidInput", tc.key)
			}
			if !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Fatalf("ValidateKey(%q) error = %v, want errors.Is(_, ErrInvalidInput)", tc.key, err)
			}
		})
	}
}

func TestShardPrefix(t *testing.T) {
	keys := []objectstore.ObjectKey{
		"0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a",
		"object-1",
		"alpha_beta.gamma",
	}

	for i := range 10000 {
		candidate := objectstore.ObjectKey(fmt.Sprintf("leadzero-%d", i))
		sum := sha256.Sum256([]byte(candidate))
		if sum[0] < 0x10 && sum[1] < 0x10 {
			keys = append(keys, candidate)
			break
		}
	}

	for _, key := range keys {
		h0, h1 := objectstore.ShardPrefix(key)
		sum := sha256.Sum256([]byte(key))
		wantH0 := hex.EncodeToString(sum[0:1])
		wantH1 := hex.EncodeToString(sum[1:2])

		if h0 != wantH0 || h1 != wantH1 {
			t.Fatalf("ShardPrefix(%q) = (%q, %q), want (%q, %q)", key, h0, h1, wantH0, wantH1)
		}
		if len(h0) != 2 || len(h1) != 2 {
			t.Fatalf("ShardPrefix(%q) lengths = (%d, %d), want (2, 2)", key, len(h0), len(h1))
		}
		if h0 != strings.ToLower(h0) || h1 != strings.ToLower(h1) {
			t.Fatalf("ShardPrefix(%q) = (%q, %q), must be lowercase hex", key, h0, h1)
		}
	}
}

func TestRemoteObjectKeyAndLocalObjectRelPath(t *testing.T) {
	key := objectstore.ObjectKey("0195f1a2-3b4c-7d8e-9f0a-1b2c3d4e5f6a")
	h0, h1 := objectstore.ShardPrefix(key)

	remoteKey, err := objectstore.RemoteObjectKey(key)
	if err != nil {
		t.Fatalf("RemoteObjectKey(%q) error = %v", key, err)
	}
	wantRemote := fmt.Sprintf("objects/%s/%s/%s", h0, h1, key)
	if remoteKey != wantRemote {
		t.Fatalf("RemoteObjectKey(%q) = %q, want %q", key, remoteKey, wantRemote)
	}

	localPath, err := objectstore.LocalObjectRelPath(key)
	if err != nil {
		t.Fatalf("LocalObjectRelPath(%q) error = %v", key, err)
	}
	wantLocal := filepath.Join("objects", h0, h1, string(key)+".data")
	if localPath != wantLocal {
		t.Fatalf("LocalObjectRelPath(%q) = %q, want %q", key, localPath, wantLocal)
	}

	for _, bad := range []objectstore.ObjectKey{"", ".", "..", "a/b", objectstore.ObjectKey(strings.Repeat("x", 129))} {
		if _, err := objectstore.RemoteObjectKey(bad); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("RemoteObjectKey(%q) error = %v, want ErrInvalidInput", bad, err)
		}
		if _, err := objectstore.LocalObjectRelPath(bad); !errors.Is(err, objectstore.ErrInvalidInput) {
			t.Fatalf("LocalObjectRelPath(%q) error = %v, want ErrInvalidInput", bad, err)
		}
	}
}
