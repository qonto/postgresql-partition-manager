package config_test

import (
	"strings"
	"testing"

	"github.com/qonto/postgresql-partition-manager/internal/infra/config"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFromViperCopyReloptions(t *testing.T) {
	testCases := []struct {
		name     string
		setting  string
		expected bool
	}{
		{"absent", "", true},
		{"enabled", "copyReloptions: true", true},
		{"disabled", "copyReloptions: false", false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := viper.New()
			v.SetConfigType("yaml")

			// "initialRetention" is set, so that both defaults are applied independently
			content := "partitions:\n  logs:\n    retention: 2\n    initialRetention: 1\n    " + tc.setting + "\n"
			require.NoError(t, v.ReadConfig(strings.NewReader(content)))

			c, err := config.FromViper(v)
			require.NoError(t, err)

			assert.Equal(t, tc.expected, c.Partitions["logs"].CopyReloptions)
			assert.Equal(t, 1, c.Partitions["logs"].InitialRetention)
		})
	}
}
