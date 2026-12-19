//go:build linux

package egress

import (
	"errors"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress/bpf"
	"golang.org/x/sys/unix"
)

func TestApplyTAPOwnership(t *testing.T) {
	type call struct {
		fd  int
		req uint
		val int
	}
	var calls []call
	rec := func(fd int, req uint, val int) error {
		calls = append(calls, call{fd: fd, req: req, val: val})
		return nil
	}

	if err := applyTAPOwnership(7, "btap0", 0, 0, rec); err != nil {
		t.Fatalf("applyTAPOwnership(0,0): %v", err)
	}
	if len(calls) != 0 {
		t.Fatalf("expected no ioctls for zero uid/gid, got %+v", calls)
	}

	if err := applyTAPOwnership(7, "btap0", 1001, 1002, rec); err != nil {
		t.Fatalf("applyTAPOwnership(1001,1002): %v", err)
	}
	want := []call{
		{fd: 7, req: unix.TUNSETOWNER, val: 1001},
		{fd: 7, req: unix.TUNSETGROUP, val: 1002},
	}
	if len(calls) != len(want) {
		t.Fatalf("ioctls = %+v, want %+v", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("ioctl[%d] = %+v, want %+v", i, calls[i], want[i])
		}
	}

	wantErr := errors.New("eperm")
	failOwner := func(fd int, req uint, val int) error {
		if req == unix.TUNSETOWNER {
			return wantErr
		}
		return nil
	}
	if err := applyTAPOwnership(7, "btap0", 1001, 1002, failOwner); !errors.Is(err, wantErr) {
		t.Fatalf("TUNSETOWNER error = %v, want %v", err, wantErr)
	}
}

func TestNewTAPIsolatorRejectsNegativeOwner(t *testing.T) {
	if _, err := NewTAPIsolator(TAPIsolatorOptions{OwnerUID: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative OwnerUID err = %v, want ErrInvalidInput", err)
	}
	if _, err := NewTAPIsolator(TAPIsolatorOptions{OwnerGID: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("negative OwnerGID err = %v, want ErrInvalidInput", err)
	}
}

func TestSendNetlinkAndWaitAckRetriesEINTR(t *testing.T) {
	buildAck := func(errCode int32) []byte {
		var resp [20]byte
		bo := bpf.HostByteOrder()
		bo.PutUint32(resp[0:4], 20)
		bo.PutUint16(resp[4:6], unix.NLMSG_ERROR)
		bo.PutUint32(resp[16:20], uint32(errCode))
		return resp[:]
	}

	sendCalls := 0
	recvCalls := 0
	err := sendNetlinkAndWaitAckOps(
		9,
		[]byte("msg"),
		func(fd int, p []byte) error {
			sendCalls++
			if sendCalls <= 2 {
				return unix.EINTR
			}
			return nil
		},
		func(fd int, p []byte) (int, error) {
			recvCalls++
			if recvCalls <= 2 {
				return 0, unix.EINTR
			}
			ack := buildAck(0)
			copy(p, ack)
			return len(ack), nil
		},
	)
	if err != nil {
		t.Fatalf("sendNetlinkAndWaitAckOps ACK err = %v, want nil", err)
	}
	if sendCalls != 3 || recvCalls != 3 {
		t.Fatalf("retry counts send=%d recv=%d, want 3/3", sendCalls, recvCalls)
	}

	err = sendNetlinkAndWaitAckOps(
		9,
		[]byte("msg"),
		func(fd int, p []byte) error { return nil },
		func(fd int, p []byte) (int, error) {
			ack := buildAck(-int32(unix.EEXIST))
			copy(p, ack)
			return len(ack), nil
		},
	)
	if !errors.Is(err, unix.EEXIST) {
		t.Fatalf("NLMSG_ERROR(-EEXIST) = %v, want EEXIST", err)
	}
}
