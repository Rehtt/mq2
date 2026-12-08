package broker

import "errors"

var (
	ErrTopicExists          = errors.New("topic 已存在")
	ErrTopicNotFound        = errors.New("找不到 topic")
	ErrSubscriptionExists   = errors.New("subscription 已存在")
	ErrSubscriptionNotFound = errors.New("找不到 subscription")
)
