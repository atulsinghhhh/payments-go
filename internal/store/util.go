package store

import "sort"

func sortByCreatedDesc(o []Outbox) {
	sort.SliceStable(o, func(i, j int) bool { return o[i].CreatedAt.After(o[j].CreatedAt) })
}
