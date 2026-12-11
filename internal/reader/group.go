package reader

import (
	"context"
	"fmt"

	"shmfolio/internal/control"
	"shmfolio/internal/producer"
)

// Group is one member process of a shared consumer group. It reuses the
// ordinary subscriber ticket and loan/read/ack/close calls; the server routes
// its borrows through the group's competing-consumer scheduler.
type Group struct {
	*Subscriber
	Name string
	View producer.GroupView
}

// JoinGroup joins (or creates) the named subscription. The returned member
// ticket is specific to this process; every member of the group receives a
// disjoint share of the pages until it acknowledges or leaves.
func JoinGroup(ctx context.Context, client control.Client, group, member string, start uint64) (*Group, error) {
	response, err := client.Call(ctx, control.Request{
		Op:         control.GroupJoin,
		Group:      group,
		Subscriber: member,
		Next:       start,
	})
	if err != nil {
		return nil, err
	}
	if response.Position == nil || response.Position.Session == "" {
		return nil, fmt.Errorf("group_join response omitted the member ticket")
	}
	sub := &Subscriber{client: client, cache: NewCache(4), position: *response.Position}
	g := &Group{Subscriber: sub, Name: group}
	if response.Group != nil {
		g.View = *response.Group
	}
	return g, nil
}
