package volume

import "github.com/starsrc/bowl/internal/volume/ext4blk"

type StatsProvider interface {
	ImageCacheStats() (total int, idle int)
	Ext4BlkStats() ext4blk.IOStatsSnapshot
	ActiveFuseMountCount() int
}

func (s *pgStore) ImageCacheStats() (total int, idle int) {
	if s == nil || s.imgCache == nil {
		return 0, 0
	}
	return s.imgCache.Stats()
}

func (s *pgStore) Ext4BlkStats() ext4blk.IOStatsSnapshot {
	if s == nil || s.imgCache == nil {
		return ext4blk.IOStatsSnapshot{}
	}
	return s.imgCache.IOStats()
}

func (s *pgStore) ActiveFuseMountCount() int {
	if s == nil {
		return 0
	}
	s.fuseMu.RLock()
	n := len(s.fuseMounts)
	s.fuseMu.RUnlock()
	return n
}
