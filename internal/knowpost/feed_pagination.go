package knowpost

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/zhiguang/app/pkg/errcode"
)

const nullFeedTime = "null"

type feedCursor struct {
	id   uint64
	time *int64
	top  bool
	page int
}

type feedWindow struct {
	limit, offset int
	before        feedCursor
}

func parseFeedCursor(raw string, mine bool) (feedCursor, error) {
	if raw == "" {
		return feedCursor{}, nil
	}
	invalid := errcode.ErrBadRequest.WithMsg("invalid feed cursor")
	// A uint64 ID and three other scalar fields fit well within this limit.
	if len(raw) > 80 {
		return feedCursor{}, invalid
	}
	fields := strings.Split(raw, ":")
	if len(fields) != 4 {
		return feedCursor{}, invalid
	}
	if !feedCursorPrefixMatches(fields[0], mine) {
		return feedCursor{}, invalid
	}
	id, idErr := strconv.ParseUint(fields[2], 10, 64)
	page, pageErr := strconv.Atoi(fields[3])
	if idErr != nil || id == 0 || pageErr != nil || page < 2 || page == math.MaxInt {
		return feedCursor{}, invalid
	}
	cursor := feedCursor{id: id, page: page, top: fields[0] == "m1"}
	if fields[1] == nullFeedTime && !mine {
		return cursor, nil
	}
	stamp, err := strconv.ParseInt(fields[1], 10, 32)
	if err != nil || stamp < 0 {
		return feedCursor{}, invalid
	}
	cursor.time = &stamp
	return cursor, nil
}

func nextFeedCursor(last KnowPostFeedRow, nextPage int, mine bool) string {
	prefix, stamp := "p", nullFeedTime
	sortTime := last.PublishedUnix
	if mine {
		prefix = "m0"
		if last.IsTop {
			prefix = "m1"
		}
		sortTime = last.CreatedUnix
	}
	if sortTime != nil {
		stamp = strconv.FormatInt(*sortTime, 10)
	}
	return fmt.Sprintf("%s:%s:%d:%d", prefix, stamp, last.ID, nextPage)
}

func feedCursorPrefixMatches(prefix string, mine bool) bool {
	if mine {
		return prefix == "m0" || prefix == "m1"
	}
	return prefix == "p"
}
