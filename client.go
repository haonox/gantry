// Package gantry runs typed background jobs on Redis. A task name identifies
// its JSON schema. A queue groups tasks that share execution capacity.
package gantry

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/haonox/gantry/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

// Destination selects a queue. A Client applies its exact-name routes on
// enqueue. An explicit Queue bypasses routing. Workers consume one queue.
type Destination interface {
	destination(task string) (*Queue, error)
}

// Client borrows its Redis connection. Its routing table is immutable.
type Client struct {
	redis     redis.Scripter
	namespace string
	fallback  *Queue
	routes    map[string]*Queue
}

// Route maps an exact task name to a queue. See Task.RouteTo.
type Route struct{ Task, Queue string }

// ClientOptions controls queue isolation and producer routing.
type ClientOptions struct {
	Namespace    string // Defaults to "default".
	DefaultQueue string // Defaults to "default".
	Routes       []Route
}

func validName(s string) bool {
	return s != "" && utf8.ValidString(s) && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "{}\x00")
}

// NewClient uses the default namespace and queue. It performs no I/O.
// A nil Redis client is a programming error and panics.
func NewClient(rdb redis.Scripter) *Client {
	c, err := NewClientWith(rdb, ClientOptions{})
	if err != nil {
		panic(err)
	}
	return c
}

// NewClientWith validates and copies routes without connecting to Redis.
func NewClientWith(rdb redis.Scripter, opts ClientOptions) (*Client, error) {
	if rdb == nil || (reflect.ValueOf(rdb).Kind() == reflect.Pointer && reflect.ValueOf(rdb).IsNil()) {
		return nil, errors.New("gantry: nil Redis client")
	}
	if opts.Namespace == "" {
		opts.Namespace = "default"
	}
	if opts.DefaultQueue == "" {
		opts.DefaultQueue = "default"
	}
	if !validName(opts.Namespace) || !validName(opts.DefaultQueue) {
		return nil, errors.New("gantry: invalid namespace or default queue")
	}
	c := &Client{redis: rdb, namespace: opts.Namespace, routes: make(map[string]*Queue, len(opts.Routes))}
	c.fallback = c.Queue(opts.DefaultQueue)
	for _, route := range opts.Routes {
		if !validName(route.Task) || !validName(route.Queue) {
			return nil, errors.New("gantry: invalid task route")
		}
		if _, ok := c.routes[route.Task]; ok {
			return nil, fmt.Errorf("gantry: duplicate route for %q", route.Task)
		}
		c.routes[route.Task] = c.Queue(route.Queue)
	}
	return c, nil
}

// Queue returns a handle without opening a connection. Invalid names are
// rejected on use, including during worker construction, with no fallback.
func (c *Client) Queue(name string) *Queue {
	q := &Queue{name: name}
	if c != nil && c.redis != nil && validName(name) {
		q.store = redisstore.New(c.redis, c.namespace, name)
	}
	return q
}

func (c *Client) destination(task string) (*Queue, error) {
	if c == nil || c.fallback == nil {
		return nil, errors.New("gantry: invalid client")
	}
	if q := c.routes[task]; q != nil {
		return q, nil
	}
	return c.fallback, nil
}

func resolve(dest Destination, task string) (*Queue, error) {
	if dest == nil {
		return nil, errors.New("gantry: nil destination")
	}
	return dest.destination(task)
}
