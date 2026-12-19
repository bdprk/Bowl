package bpf

import (
	"encoding/binary"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

const (
	ProgramName = "bowl_tap_guard"

	RulesMapName = "sandbox_rules"

	RulesMapMaxEntries = 4096

	SkbOffsetIfindex = 40
	SkbOffsetData    = 76
	SkbOffsetDataEnd = 80

	TCActOK   = 0
	TCActShot = 2

	EthHeaderLen = 14
	ARPFrameLen  = 42
	IPv4MinEnd   = 34
	TCPMinLen    = 20

	EthPArp      uint16 = 0x0806
	EthPIp       uint16 = 0x0800
	ARPHrdEth    uint16 = 1
	ARPOpReq     uint16 = 1
	ARPOpReply   uint16 = 2
	IPProtoTCP          = 6
	IPv4FragMask uint16 = 0x3FFF
)

type TapRule struct {
	GuestMAC    [6]byte
	ProxyPortBE uint16
	GuestIPBE   uint32
	HostIPBE    uint32
}

const (
	TapRuleSize         = int(unsafe.Sizeof(TapRule{}))
	TapRuleOffGuestMAC  = int(unsafe.Offsetof(TapRule{}.GuestMAC))
	TapRuleOffProxyPort = int(unsafe.Offsetof(TapRule{}.ProxyPortBE))
	TapRuleOffGuestIP   = int(unsafe.Offsetof(TapRule{}.GuestIPBE))
	TapRuleOffHostIP    = int(unsafe.Offsetof(TapRule{}.HostIPBE))
)

var (
	_ [16 - TapRuleSize]byte
	_ [TapRuleSize - 16]byte
)

func HostByteOrder() binary.ByteOrder {
	var b [2]byte
	binary.NativeEndian.PutUint16(b[:], 0x0102)
	if b[0] == 0x02 {
		return binary.LittleEndian
	}
	return binary.BigEndian
}

func NewTapRule(guestMAC [6]byte, proxyPort uint16, guestIP, hostIP [4]byte) TapRule {
	return NewTapRuleForByteOrder(guestMAC, proxyPort, guestIP, hostIP, HostByteOrder())
}

func NewTapRuleForByteOrder(guestMAC [6]byte, proxyPort uint16, guestIP, hostIP [4]byte, bo binary.ByteOrder) TapRule {
	return TapRule{
		GuestMAC:    guestMAC,
		ProxyPortBE: HtonsForByteOrder(proxyPort, bo),
		GuestIPBE:   bo.Uint32(guestIP[:]),
		HostIPBE:    bo.Uint32(hostIP[:]),
	}
}

func (r *TapRule) SetProxyPort(port uint16) {
	r.ProxyPortBE = Htons(port)
}

func Htons(v uint16) uint16 {
	return HtonsForByteOrder(v, HostByteOrder())
}

func HtonsForByteOrder(v uint16, bo binary.ByteOrder) uint16 {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return bo.Uint16(b[:])
}

func RulesMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name:       RulesMapName,
		Type:       ebpf.Hash,
		KeySize:    4,
		ValueSize:  uint32(TapRuleSize),
		MaxEntries: RulesMapMaxEntries,
	}
}

func NewTapGuardProgramSpec(rulesMapFD int) *ebpf.ProgramSpec {
	return &ebpf.ProgramSpec{
		Name:         ProgramName,
		Type:         ebpf.SchedCLS,
		License:      "Dual MIT/GPL",
		Instructions: BuildTapGuardInstructions(rulesMapFD, HostByteOrder()),
	}
}

func BuildTapGuardInstructions(rulesMapFD int, bo binary.ByteOrder) asm.Instructions {
	if bo == nil {
		bo = HostByteOrder()
	}

	const (
		labelCheckARP = "check_arp"
		labelARPOpOK  = "arp_op_ok"
		labelDrop     = "drop"
	)

	ethPArp := int32(HtonsForByteOrder(EthPArp, bo))
	ethPIp := int32(HtonsForByteOrder(EthPIp, bo))
	arpHrdEth := int32(HtonsForByteOrder(ARPHrdEth, bo))
	arpOpReq := int32(HtonsForByteOrder(ARPOpReq, bo))
	arpOpReply := int32(HtonsForByteOrder(ARPOpReply, bo))
	fragMask := int32(HtonsForByteOrder(IPv4FragMask, bo))

	return asm.Instructions{

		asm.Mov.Reg(asm.R6, asm.R1),

		asm.LoadMem(asm.R2, asm.R6, SkbOffsetIfindex, asm.Word),
		asm.StoreMem(asm.RFP, -4, asm.R2, asm.Word),

		asm.LoadMapPtr(asm.R1, rulesMapFD),
		asm.Mov.Reg(asm.R2, asm.RFP),
		asm.Add.Imm(asm.R2, -4),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, labelDrop),

		asm.Mov.Reg(asm.R7, asm.R0),

		asm.LoadMem(asm.R1, asm.R6, SkbOffsetData, asm.Word),
		asm.LoadMem(asm.R2, asm.R6, SkbOffsetDataEnd, asm.Word),

		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, EthHeaderLen),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 6, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffGuestMAC), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 10, asm.Half),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffGuestMAC+4), asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 12, asm.Half),
		asm.JEq.Imm(asm.R3, ethPArp, labelCheckARP),
		asm.JNE.Imm(asm.R3, ethPIp, labelDrop),

		asm.LoadMem(asm.R8, asm.R7, int16(TapRuleOffProxyPort), asm.Half),
		asm.JEq.Imm(asm.R8, 0, labelDrop),

		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, IPv4MinEnd),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R4, asm.R1, 14, asm.Byte),
		asm.Mov.Reg(asm.R3, asm.R4),
		asm.RSh.Imm(asm.R3, 4),
		asm.JNE.Imm(asm.R3, 4, labelDrop),
		asm.And.Imm(asm.R4, 0x0f),
		asm.JLT.Imm(asm.R4, 5, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 20, asm.Half),
		asm.And.Imm(asm.R3, fragMask),
		asm.JNE.Imm(asm.R3, 0, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 23, asm.Byte),
		asm.JNE.Imm(asm.R3, IPProtoTCP, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 26, asm.Word),
		asm.LoadMem(asm.R5, asm.R7, int16(TapRuleOffGuestIP), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R5, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 30, asm.Word),
		asm.LoadMem(asm.R5, asm.R7, int16(TapRuleOffHostIP), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R5, labelDrop),

		asm.LSh.Imm(asm.R4, 2),
		asm.Mov.Reg(asm.R3, asm.R1),
		asm.Add.Imm(asm.R3, EthHeaderLen),
		asm.Add.Reg(asm.R3, asm.R4),

		asm.Mov.Reg(asm.R5, asm.R3),
		asm.Add.Imm(asm.R5, TCPMinLen),
		asm.JGT.Reg(asm.R5, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R3, 2, asm.Half),
		asm.JNE.Reg(asm.R3, asm.R8, labelDrop),

		asm.Mov.Imm(asm.R0, TCActOK),
		asm.Return(),

		asm.Mov.Reg(asm.R3, asm.R1).WithSymbol(labelCheckARP),
		asm.Add.Imm(asm.R3, ARPFrameLen),
		asm.JGT.Reg(asm.R3, asm.R2, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 14, asm.Half),
		asm.JNE.Imm(asm.R3, arpHrdEth, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 16, asm.Half),
		asm.JNE.Imm(asm.R3, ethPIp, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 18, asm.Byte),
		asm.JNE.Imm(asm.R3, 6, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 19, asm.Byte),
		asm.JNE.Imm(asm.R3, 4, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 20, asm.Half),
		asm.JEq.Imm(asm.R3, arpOpReq, labelARPOpOK),
		asm.JNE.Imm(asm.R3, arpOpReply, labelDrop),

		asm.LoadMem(asm.R3, asm.R1, 22, asm.Word).WithSymbol(labelARPOpOK),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffGuestMAC), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 26, asm.Half),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffGuestMAC+4), asm.Half),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 28, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffGuestIP), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),
		asm.LoadMem(asm.R3, asm.R1, 38, asm.Word),
		asm.LoadMem(asm.R4, asm.R7, int16(TapRuleOffHostIP), asm.Word),
		asm.JNE.Reg(asm.R3, asm.R4, labelDrop),

		asm.Mov.Imm(asm.R0, TCActOK),
		asm.Return(),

		asm.Mov.Imm(asm.R0, TCActShot).WithSymbol(labelDrop),
		asm.Return(),
	}
}
