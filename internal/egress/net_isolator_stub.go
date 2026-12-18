//go:build !linux

package egress

func NewTAPIsolator(_ TAPIsolatorOptions) (NetIsolator, error) {
	return nil, ErrUnsupported
}
