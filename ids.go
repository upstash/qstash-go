package qstash

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	dotSegment      = regexp.MustCompile(`(?i)^(\.|%2e){1,2}$`)
	invalidIdSymbol = regexp.MustCompile(`[/\\?#\x00-\x1f\x7f]`)
)

// validateIds checks that every id is a single, non-empty URL path segment.
func validateIds(ids ...string) error {
	for _, id := range ids {
		if strings.TrimSpace(id) == "" {
			return fmt.Errorf("id or name must not be empty")
		}
		if dotSegment.MatchString(strings.TrimSpace(id)) || invalidIdSymbol.MatchString(id) {
			return fmt.Errorf("invalid id or name: %q", id)
		}
	}
	return nil
}
