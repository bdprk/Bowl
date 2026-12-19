package bpf

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"testing"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

func TestTapRuleLayoutAndEncoding(t *testing.T) {
	if got := unsafe.Sizeof(TapRule{}); got != 16 {
		t.Fatalf("sizeof(TapRule) = %d, want 16", got)
	}
	if TapRuleOffGuestMAC != 0 || TapRuleOffProxyPort != 6 || TapRuleOffGuestIP != 8 || TapRuleOffHostIP != 12 {
		t.Fatalf("unexpected offsets: mac=%d port=%d guest=%d host=%d",
			TapRuleOffGuestMAC, TapRuleOffProxyPort, TapRuleOffGuestIP, TapRuleOffHostIP)
	}

	mac := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x01, 0x02}
	guestIP := [4]byte{10, 200, 0, 2}
	hostIP := [4]byte{10, 200, 0, 1}

	for _, tc := range []struct {
		name string
		bo   binary.ByteOrder
	}{
		{name: "little-endian", bo: binary.LittleEndian},
		{name: "big-endian", bo: binary.BigEndian},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := NewTapRuleForByteOrder(mac, 31280, guestIP, hostIP, tc.bo)
			var buf bytes.Buffer
			if err := binary.Write(&buf, tc.bo, rule); err != nil {
				t.Fatalf("binary.Write: %v", err)
			}
			raw := buf.Bytes()
			if len(raw) != 16 {
				t.Fatalf("encoded length = %d, want 16", len(raw))
			}
			if !bytes.Equal(raw[0:6], mac[:]) {
				t.Fatalf("encoded MAC = %x, want %x", raw[0:6], mac)
			}
			if gotPort := binary.BigEndian.Uint16(raw[6:8]); gotPort != 31280 {
				t.Fatalf("wire ProxyPort = %d, want 31280", gotPort)
			}
			if !bytes.Equal(raw[8:12], guestIP[:]) {
				t.Fatalf("wire GuestIP = %v, want %v", raw[8:12], guestIP)
			}
			if !bytes.Equal(raw[12:16], hostIP[:]) {
				t.Fatalf("wire HostIP = %v, want %v", raw[12:16], hostIP)
			}
		})
	}
}

func TestMapAndProgramSpecsAndAssembly(t *testing.T) {
	ms := RulesMapSpec()
	if ms.Name != RulesMapName || ms.Type != ebpf.Hash || ms.KeySize != 4 || ms.ValueSize != 16 || ms.MaxEntries == 0 {
		t.Fatalf("unexpected map spec: %+v", ms)
	}

	ps := NewTapGuardProgramSpec(42)
	if ps.Name != ProgramName || ps.Type != ebpf.SchedCLS || ps.License == "" {
		t.Fatalf("unexpected program spec: %+v", ps)
	}
	if len(ps.Instructions) < 50 || len(ps.Instructions) > 120 {
		t.Fatalf("unexpected instruction count: %d", len(ps.Instructions))
	}

	symbols := make(map[string]int)
	for i, ins := range ps.Instructions {
		if sym := ins.Symbol(); sym != "" {
			if _, dup := symbols[sym]; dup {
				t.Fatalf("duplicate symbol %q at instruction %d", sym, i)
			}
			symbols[sym] = i
		}
	}
	for i, ins := range ps.Instructions {
		if ref := ins.Reference(); ref != "" {
			target, ok := symbols[ref]
			if !ok {
				t.Fatalf("unresolved reference %q at instruction %d", ref, i)
			}
			if target <= i {
				t.Fatalf("backward jump %q from %d to %d violates linear DAG", ref, i, target)
			}
		}
	}

	for _, bo := range []binary.ByteOrder{binary.LittleEndian, binary.BigEndian} {
		insns := BuildTapGuardInstructions(42, bo)
		if runtime.GOOS == "linux" {
			var out bytes.Buffer
			if err := insns.Marshal(&out, bo); err != nil {
				t.Fatalf("Marshal(%v): %v", bo, err)
			}
			if out.Len() == 0 || out.Len()%8 != 0 {
				t.Fatalf("unexpected marshaled bytecode size: %d", out.Len())
			}
			continue
		}

		var sawLookup bool
		for i, ins := range insns {
			if ins.OpCode.JumpOp() == asm.Call {
				if asm.BuiltinFunc(ins.Constant) != asm.FnMapLookupElem {
					t.Fatalf("instruction %d: unexpected helper %v", i, ins.Constant)
				}
				sawLookup = true
				continue
			}
			if ins.Reference() != "" {
				ins.Offset = 1
			}
			var out bytes.Buffer
			if _, err := ins.Marshal(&out, bo); err != nil {
				t.Fatalf("instruction %d (%v) Marshal(%v): %v", i, ins, bo, err)
			}
		}
		if !sawLookup {
			t.Fatalf("expected FnMapLookupElem call in program")
		}
	}
}

func TestTapGuardBytecodeExecution(t *testing.T) {
	const (
		ifindex   uint32 = 7
		proxyPort uint16 = 41234
	)
	guestMAC := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x00, 0x01}
	otherMAC := [6]byte{0x02, 0x42, 0x0a, 0x00, 0x00, 0x02}
	hostMAC := [6]byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	guestIP := [4]byte{10, 200, 0, 2}
	hostIP := [4]byte{10, 200, 0, 1}
	otherIP := [4]byte{10, 200, 0, 5}
	imdsIP := [4]byte{169, 254, 169, 254}

	makeTCPPacket := func(srcMAC [6]byte, srcIP, dstIP [4]byte, dstPort uint16, proto byte, fragOff uint16, ihl byte) []byte {
		ipLen := int(ihl) * 4
		pkt := make([]byte, 14+ipLen+20)
		copy(pkt[0:6], hostMAC[:])
		copy(pkt[6:12], srcMAC[:])
		binary.BigEndian.PutUint16(pkt[12:14], EthPIp)
		pkt[14] = (4 << 4) | (ihl & 0x0f)
		binary.BigEndian.PutUint16(pkt[20:22], fragOff)
		pkt[23] = proto
		copy(pkt[26:30], srcIP[:])
		copy(pkt[30:34], dstIP[:])
		tcpOff := 14 + ipLen
		binary.BigEndian.PutUint16(pkt[tcpOff:tcpOff+2], 50000)
		binary.BigEndian.PutUint16(pkt[tcpOff+2:tcpOff+4], dstPort)
		return pkt
	}

	makeARPPacket := func(ethSrc, sha [6]byte, spa, tpa [4]byte, op uint16) []byte {
		pkt := make([]byte, 42)
		copy(pkt[0:6], []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
		copy(pkt[6:12], ethSrc[:])
		binary.BigEndian.PutUint16(pkt[12:14], EthPArp)
		binary.BigEndian.PutUint16(pkt[14:16], ARPHrdEth)
		binary.BigEndian.PutUint16(pkt[16:18], EthPIp)
		pkt[18] = 6
		pkt[19] = 4
		binary.BigEndian.PutUint16(pkt[20:22], op)
		copy(pkt[22:28], sha[:])
		copy(pkt[28:32], spa[:])
		copy(pkt[38:42], tpa[:])
		return pkt
	}

	for _, boCase := range []struct {
		name string
		bo   binary.ByteOrder
	}{
		{name: "le", bo: binary.LittleEndian},
		{name: "be", bo: binary.BigEndian},
	} {
		t.Run(boCase.name, func(t *testing.T) {
			bo := boCase.bo
			insns := BuildTapGuardInstructions(99, bo)
			activeRule := NewTapRuleForByteOrder(guestMAC, proxyPort, guestIP, hostIP, bo)
			preActiveRule := NewTapRuleForByteOrder(guestMAC, 0, guestIP, hostIP, bo)

			validRules := map[uint32]TapRule{ifindex: activeRule}
			preActiveRules := map[uint32]TapRule{ifindex: preActiveRule}

			cases := []struct {
				name    string
				ifindex uint32
				rules   map[uint32]TapRule
				pkt     []byte
				want    uint64
			}{
				{
					name:    "valid TCP to proxy allowed (DF set, IHL=5)",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActOK,
				},
				{
					name:    "valid TCP with IPv4 options (IHL=6) allowed",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x0000, 6),
					want:    TCActOK,
				},
				{
					name:    "missing map entry dropped",
					ifindex: ifindex + 1,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "pre-activation ProxyPortBE=0 drops TCP",
					ifindex: ifindex,
					rules:   preActiveRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "pre-activation ProxyPortBE=0 allows gateway ARP",
					ifindex: ifindex,
					rules:   preActiveRules,
					pkt:     makeARPPacket(guestMAC, guestMAC, guestIP, hostIP, ARPOpReq),
					want:    TCActOK,
				},
				{
					name:    "valid ARP reply allowed",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeARPPacket(guestMAC, guestMAC, guestIP, hostIP, ARPOpReply),
					want:    TCActOK,
				},
				{
					name:    "ARP to other sandbox IP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeARPPacket(guestMAC, guestMAC, guestIP, otherIP, ARPOpReq),
					want:    TCActShot,
				},
				{
					name:    "ARP with spoofed sender MAC dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeARPPacket(guestMAC, otherMAC, guestIP, hostIP, ARPOpReq),
					want:    TCActShot,
				},
				{
					name:    "ARP with invalid op=3 dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeARPPacket(guestMAC, guestMAC, guestIP, hostIP, 3),
					want:    TCActShot,
				},
				{
					name:    "spoofed Ethernet source MAC dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(otherMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "IPv6 dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt: func() []byte {
						p := make([]byte, 60)
						copy(p[6:12], guestMAC[:])
						binary.BigEndian.PutUint16(p[12:14], 0x86DD)
						return p
					}(),
					want: TCActShot,
				},
				{
					name:    "wrong TCP destination port dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, 5432, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "cross-sandbox destination IP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, otherIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "IMDS destination IP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, imdsIP, 80, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "spoofed source IP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, otherIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "UDP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, 53, 17, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "ICMP dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, 1, 0x4000, 5),
					want:    TCActShot,
				},
				{
					name:    "IPv4 fragment MF=1 dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x2000, 5),
					want:    TCActShot,
				},
				{
					name:    "IPv4 fragment non-zero offset dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x0001, 5),
					want:    TCActShot,
				},
				{
					name:    "truncated Ethernet frame dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     make([]byte, 13),
					want:    TCActShot,
				},
				{
					name:    "truncated IPv4+TCP frame dropped",
					ifindex: ifindex,
					rules:   validRules,
					pkt:     makeTCPPacket(guestMAC, guestIP, hostIP, proxyPort, IPProtoTCP, 0x4000, 6)[:54],
					want:    TCActShot,
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got := execTapGuardVM(t, insns, bo, tc.ifindex, tc.rules, tc.pkt)
					if got != tc.want {
						t.Fatalf("eBPF verdict = %d, want %d", got, tc.want)
					}
				})
			}
		})
	}
}

func execTapGuardVM(t *testing.T, insns asm.Instructions, bo binary.ByteOrder, ifindex uint32, rules map[uint32]TapRule, pkt []byte) uint64 {
	t.Helper()

	symbols := make(map[string]int)
	for i, ins := range insns {
		if sym := ins.Symbol(); sym != "" {
			symbols[sym] = i
		}
	}

	const (
		ctxBase   uint64 = 0x100000
		pktBase   uint64 = 0x200000
		stackBase uint64 = 0x300000
		mapBase   uint64 = 0x400000
		stackSize        = 512
	)

	var ctxMem [96]byte
	bo.PutUint32(ctxMem[SkbOffsetIfindex:], ifindex)
	bo.PutUint32(ctxMem[SkbOffsetData:], uint32(pktBase))
	bo.PutUint32(ctxMem[SkbOffsetDataEnd:], uint32(pktBase)+uint32(len(pkt)))

	var stackMem [stackSize]byte
	var mapValMem [16]byte
	hasMapVal := false

	readSlice := func(addr uint64, size int) []byte {
		switch {
		case addr >= ctxBase && addr+uint64(size) <= ctxBase+uint64(len(ctxMem)):
			off := addr - ctxBase
			return ctxMem[off : off+uint64(size)]
		case addr >= pktBase && addr+uint64(size) <= pktBase+uint64(len(pkt)):
			off := addr - pktBase
			return pkt[off : off+uint64(size)]
		case addr >= stackBase && addr+uint64(size) <= stackBase+stackSize:
			off := addr - stackBase
			return stackMem[off : off+uint64(size)]
		case hasMapVal && addr >= mapBase && addr+uint64(size) <= mapBase+uint64(len(mapValMem)):
			off := addr - mapBase
			return mapValMem[off : off+uint64(size)]
		default:
			t.Fatalf("out-of-bounds memory access at 0x%x (size %d)", addr, size)
			return nil
		}
	}

	var regs [11]uint64
	regs[1] = ctxBase
	regs[10] = stackBase + stackSize

	for pc := 0; pc < len(insns); pc++ {
		ins := insns[pc]
		class := ins.OpCode.Class()

		switch class {
		case asm.LdClass:
			regs[ins.Dst] = uint64(ins.Constant)
		case asm.LdXClass:
			addr := uint64(int64(regs[ins.Src]) + int64(ins.Offset))
			switch ins.OpCode.Size() {
			case asm.Byte:
				regs[ins.Dst] = uint64(readSlice(addr, 1)[0])
			case asm.Half:
				regs[ins.Dst] = uint64(bo.Uint16(readSlice(addr, 2)))
			case asm.Word:
				regs[ins.Dst] = uint64(bo.Uint32(readSlice(addr, 4)))
			default:
				t.Fatalf("unsupported LdX size at pc=%d: %v", pc, ins)
			}
		case asm.StXClass:
			addr := uint64(int64(regs[ins.Dst]) + int64(ins.Offset))
			switch ins.OpCode.Size() {
			case asm.Word:
				bo.PutUint32(readSlice(addr, 4), uint32(regs[ins.Src]))
			default:
				t.Fatalf("unsupported StX size at pc=%d: %v", pc, ins)
			}
		case asm.ALU64Class:
			var val uint64
			if ins.OpCode.Source() == asm.ImmSource {
				val = uint64(ins.Constant)
			} else {
				val = regs[ins.Src]
			}
			switch ins.OpCode.ALUOp() {
			case asm.Mov:
				regs[ins.Dst] = val
			case asm.Add:
				regs[ins.Dst] += val
			case asm.And:
				regs[ins.Dst] &= val
			case asm.LSh:
				regs[ins.Dst] <<= val
			case asm.RSh:
				regs[ins.Dst] >>= val
			default:
				t.Fatalf("unsupported ALU64 op at pc=%d: %v", pc, ins)
			}
		case asm.JumpClass:
			jop := ins.OpCode.JumpOp()
			if jop == asm.Exit {
				return regs[0]
			}
			if jop == asm.Call {
				if asm.BuiltinFunc(ins.Constant) != asm.FnMapLookupElem {
					t.Fatalf("unexpected helper call at pc=%d: %v", pc, ins.Constant)
				}
				key := bo.Uint32(readSlice(regs[2], 4))
				if rule, ok := rules[key]; ok {
					var b bytes.Buffer
					if err := binary.Write(&b, bo, rule); err != nil {
						t.Fatalf("encode rule: %v", err)
					}
					copy(mapValMem[:], b.Bytes())
					hasMapVal = true
					regs[0] = mapBase
				} else {
					regs[0] = 0
				}
				continue
			}

			var rhs uint64
			if ins.OpCode.Source() == asm.ImmSource {
				rhs = uint64(ins.Constant)
			} else {
				rhs = regs[ins.Src]
			}
			var taken bool
			switch jop {
			case asm.JEq:
				taken = regs[ins.Dst] == rhs
			case asm.JNE:
				taken = regs[ins.Dst] != rhs
			case asm.JGT:
				taken = regs[ins.Dst] > rhs
			case asm.JLT:
				taken = regs[ins.Dst] < rhs
			default:
				t.Fatalf("unsupported Jump op at pc=%d: %v", pc, ins)
			}
			if taken {
				target, ok := symbols[ins.Reference()]
				if !ok {
					t.Fatalf("unresolved jump target %q at pc=%d", ins.Reference(), pc)
				}
				pc = target - 1
			}
		default:
			t.Fatalf("unsupported instruction class at pc=%d: %v", pc, ins)
		}
	}
	t.Fatalf("program exited without RETURN")
	return TCActShot
}
