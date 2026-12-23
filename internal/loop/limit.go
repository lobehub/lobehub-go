package loop

import v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"

// Limit takes the caller's clock as input. A rejected retry does not
// consume another iteration. Tokens from all accepted attempts do count.
// "budget" ends the turn at once. The other limits leave one closing answer.
func Limit(b *v1.Budget, d *v1.RecoveryDelta, now int64) string {
	switch {
	case b.MaxTokens > 0 && d.UsedTokens >= b.MaxTokens || b.Depth > b.MaxDepth:
		return "budget"
	case b.MaxRuns > 0 && uint32(len(d.Runs)) >= b.MaxRuns:
		return "max_steps"
	case b.DeadlineMs > 0 && now >= b.DeadlineMs:
		return "deadline"
	}
	return ""
}
