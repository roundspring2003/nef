package factory

import (
	"fmt"
	"strings"
)

type QoSProfile struct {
	GBRULKbps uint64 `yaml:"gbrUlKbps"`
	GBRDLKbps uint64 `yaml:"gbrDlKbps"`
	MBRULKbps uint64 `yaml:"mbrUlKbps"`
	MBRDLKbps uint64 `yaml:"mbrDlKbps"`
}

func (q QoSProfile) validate(name string) error {
	const maxPFCPBitrate = 1<<40 - 1
	if name == "" || strings.TrimSpace(name) != name {
		return fmt.Errorf("qosProfiles: invalid profile name %q", name)
	}
	if q.GBRULKbps == 0 || q.GBRDLKbps == 0 ||
		q.GBRULKbps > q.MBRULKbps || q.GBRDLKbps > q.MBRDLKbps ||
		q.MBRULKbps > maxPFCPBitrate || q.MBRDLKbps > maxPFCPBitrate {
		return fmt.Errorf("qosProfiles[%q]: GBR and MBR must satisfy 0 < GBR <= MBR <= %d Kbps in both directions",
			name, maxPFCPBitrate)
	}
	return nil
}

func (c *Config) HasQoSProfiles() bool {
	c.RLock()
	defer c.RUnlock()
	return c.Configuration != nil && len(c.Configuration.QoSProfiles) != 0
}

func (c *Config) QoSProfile(name string) (QoSProfile, bool) {
	c.RLock()
	defer c.RUnlock()
	profile, ok := c.Configuration.QoSProfiles[name]
	return profile, ok
}

func (c *Config) QoSStatePath() string {
	c.RLock()
	defer c.RUnlock()
	if c.Configuration == nil {
		return ""
	}
	return c.Configuration.QoSStateFile
}
