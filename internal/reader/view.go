package reader

import (
	"container/list"
	"errors"
	"fmt"
	"sync"

	"shmfolio/internal/region"
)

type key struct {
	path       string
	layout     region.Layout
	generation uint64
}

type cached struct {
	key     key
	mapping *region.Mapping
}

type Cache struct {
	mu       sync.Mutex
	index    map[key]*list.Element
	order    list.List
	capacity int
	closed   bool
}

func NewCache(capacity int) *Cache {
	return &Cache{index: make(map[key]*list.Element), capacity: max(1, capacity)}
}

func (c *Cache) Read(desc region.Descriptor, withSamples bool) (region.Page, error) {
	offset, err := desc.Layout.Offset(desc.Slot)
	if err != nil || offset != desc.Offset || desc.Sequence == 0 || desc.Generation == 0 {
		return region.Page{}, fmt.Errorf("invalid page location for sequence %d", desc.Sequence)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return region.Page{}, fmt.Errorf("reader cache closed")
	}
	id := key{desc.Path, desc.Layout, desc.Generation}
	mapping, err := c.get(id)
	if err != nil {
		return region.Page{}, err
	}
	page, err := mapping.Read(desc.Slot, desc.Sequence, withSamples)
	if err != nil {
		return region.Page{}, err
	}
	if page.Descriptor != desc {
		return region.Page{}, fmt.Errorf("%w: descriptor does not match page %d", region.ErrChanged, desc.Sequence)
	}
	return page, nil
}

func (c *Cache) get(id key) (*region.Mapping, error) {
	if found := c.index[id]; found != nil {
		c.order.MoveToFront(found)
		return found.Value.(cached).mapping, nil
	}
	mapping, err := region.Open(id.path, id.layout)
	if err != nil {
		return nil, err
	}
	if c.order.Len() == c.capacity {
		old := c.order.Back()
		victim := old.Value.(cached)
		delete(c.index, victim.key)
		c.order.Remove(old)
		if err := victim.mapping.Close(); err != nil {
			return nil, errors.Join(err, mapping.Close())
		}
	}
	c.index[id] = c.order.PushFront(cached{key: id, mapping: mapping})
	return mapping, nil
}

func (c *Cache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var result error
	for _, element := range c.index {
		result = errors.Join(result, element.Value.(cached).mapping.Close())
	}
	clear(c.index)
	c.order.Init()
	return result
}
