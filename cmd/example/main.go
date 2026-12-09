package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	mqclient "github.com/Rehtt/mq2/pkg/client"
)

func main() {
	ctx := context.Background()

	c, err := mqclient.New("localhost:9090")
	if err != nil {
		log.Fatalf("连接服务失败: %v", err)
	}
	defer c.Close()

	demoPush(ctx, c)
	demoPull(ctx, c)
	demoDelay(ctx, c)
	demoVisibilityTimeout(ctx, c)
	demoGetMessage(ctx, c)

	fmt.Println("\n[全部示例执行完成]")
}

func setupDemoQueue(ctx context.Context, c *mqclient.Client, topic, sub string) (func(), error) {
	if _, err := c.CreateTopic(ctx, topic); err != nil {
		return nil, fmt.Errorf("创建主题 %q 失败: %w", topic, err)
	}
	deleteTopic := func() {
		if err := c.DeleteTopic(ctx, topic); err != nil {
			log.Printf("删除主题 %q 失败: %v", topic, err)
		}
	}
	if _, err := c.CreateSubscription(ctx, sub, topic, 30*time.Second); err != nil {
		deleteTopic()
		return nil, fmt.Errorf("创建订阅 %q 失败: %w", sub, err)
	}
	return func() {
		if err := c.DeleteSubscription(ctx, sub); err != nil {
			log.Printf("删除订阅 %q 失败: %v", sub, err)
		}
		deleteTopic()
	}, nil
}

// ═══════════════════════════════════════════════════════════════════════════
// 示例 1：推模式
// ═══════════════════════════════════════════════════════════════════════════

func demoPush(ctx context.Context, c *mqclient.Client) {
	fmt.Println("\n━━━ 示例 1：推模式 ━━━")

	cleanup, err := setupDemoQueue(ctx, c, "push-topic", "sub-push")
	if err != nil {
		log.Print(err)
		return
	}
	defer cleanup()

	pushCtx, pushCancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		pushCancel()
		wg.Wait()
	}()

	for i := 1; i <= 2; i++ {
		name := fmt.Sprintf("worker-%d", i)
		consumer := c.NewConsumer("sub-push",
			mqclient.WithAutoAck(true),
			mqclient.WithReconnect(false),
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := consumer.Start(pushCtx, func(_ context.Context, msg *mqclient.Message) error {
				fmt.Printf("  [%s] 收到推送消息: payload=%q\n", name, string(msg.Payload))
				return nil
			}); err != nil {
				log.Printf("推送消费者 %s 失败: %v", name, err)
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)

	producer := c.NewProducer("push-topic")
	for i := 1; i <= 4; i++ {
		id, err := producer.Send(ctx, []byte(fmt.Sprintf("push-msg-%d", i)), nil)
		if err != nil {
			log.Printf("发送消息失败: %v", err)
			return
		}
		fmt.Printf("[>] 已发送: %s\n", id[:8])
	}

	time.Sleep(time.Second)
}

// ═══════════════════════════════════════════════════════════════════════════
// 示例 2：拉模式 + 可见性超时
// ═══════════════════════════════════════════════════════════════════════════

func demoPull(ctx context.Context, c *mqclient.Client) {
	fmt.Println("\n━━━ 示例 2：拉模式 ━━━")

	cleanup, err := setupDemoQueue(ctx, c, "pull-topic", "sub-pull")
	if err != nil {
		log.Print(err)
		return
	}
	defer cleanup()

	producer := c.NewProducer("pull-topic")
	for i := 1; i <= 5; i++ {
		if _, err := producer.Send(ctx, []byte(fmt.Sprintf("pull-msg-%d", i)), nil); err != nil {
			log.Printf("发送消息失败: %v", err)
			return
		}
	}
	fmt.Println("[>] 已发送 5 条消息")
	time.Sleep(300 * time.Millisecond)

	consumer := c.NewConsumer("sub-pull")

	for batch := 1; batch <= 3; batch++ {
		// 每次拉 2 条，处理窗口给 10 秒
		msgs, err := consumer.Pull(ctx, 2, 10*time.Second)
		if err != nil {
			log.Fatalf("拉消息失败: %v", err)
		}
		fmt.Printf("  [第 %d 批] 拿到 %d 条消息:\n", batch, len(msgs))
		ids := make([]string, len(msgs))
		for i, msg := range msgs {
			fmt.Printf("    payload=%q deliver_count=%d\n", string(msg.Payload), msg.DeliverCount)
			ids[i] = msg.ID
		}
		if len(ids) > 0 {
			if err := consumer.Ack(ctx, ids...); err != nil {
				log.Printf("确认消息失败: %v", err)
				return
			}
		}
	}
}

// ═══════════════════════════════════════════════════════════════════════════
// 示例 3：延时消息
// ═══════════════════════════════════════════════════════════════════════════

func demoDelay(ctx context.Context, c *mqclient.Client) {
	fmt.Println("\n━━━ 示例 3：延时消息 ━━━")

	cleanup, err := setupDemoQueue(ctx, c, "delay-topic", "sub-delay")
	if err != nil {
		log.Print(err)
		return
	}
	defer cleanup()

	producer := c.NewProducer("delay-topic")
	start := time.Now()

	if _, err := producer.SendDelay(ctx, []byte("delayed-3s"), nil, 3*time.Second); err != nil {
		log.Printf("发送延时消息失败: %v", err)
		return
	}
	if _, err := producer.SendDelay(ctx, []byte("delayed-1s"), nil, 1*time.Second); err != nil {
		log.Printf("发送延时消息失败: %v", err)
		return
	}
	if _, err := producer.Send(ctx, []byte("immediate"), nil); err != nil {
		log.Printf("发送消息失败: %v", err)
		return
	}
	fmt.Println("[>] T+0 已发送 3 条消息（立即、延时 1 秒、延时 3 秒）")

	consumer := c.NewConsumer("sub-delay")
	fmt.Println("[*] 开始轮询，预期顺序：立即 -> 1 秒延时 -> 3 秒延时")

	received := 0
	for received < 3 {
		msgs, err := consumer.Pull(ctx, 10, 0)
		if err != nil {
			log.Printf("拉取消息失败: %v", err)
			return
		}
		for _, msg := range msgs {
			elapsed := time.Since(start).Truncate(100 * time.Millisecond)
			fmt.Printf("  [delay] T+%-6s payload=%q\n", elapsed, string(msg.Payload))
			if err := consumer.Ack(ctx, msg.ID); err != nil {
				log.Printf("确认消息失败: %v", err)
				return
			}
			received++
		}
		if received < 3 {
			time.Sleep(300 * time.Millisecond)
		}
	}
}

// ═══════════════════════════════════════════════════════════════════════════
// 示例 4：可见性超时 + 续期
// ═══════════════════════════════════════════════════════════════════════════

func demoVisibilityTimeout(ctx context.Context, c *mqclient.Client) {
	fmt.Println("\n━━━ 示例 4：可见性超时 + 续期 ━━━")

	cleanup, err := setupDemoQueue(ctx, c, "vt-topic", "sub-vt")
	if err != nil {
		log.Print(err)
		return
	}
	defer cleanup()

	producer := c.NewProducer("vt-topic")
	if _, err := producer.Send(ctx, []byte("task-A"), nil); err != nil {
		log.Printf("发送消息失败: %v", err)
		return
	}
	if _, err := producer.Send(ctx, []byte("task-B"), nil); err != nil {
		log.Printf("发送消息失败: %v", err)
		return
	}
	fmt.Println("[>] 已发送 task-A 和 task-B")
	time.Sleep(300 * time.Millisecond)

	consumer := c.NewConsumer("sub-vt")

	// 先拉一条，给 2 秒处理时间
	fmt.Println("\n[1] consumer-1 拉取 task-A，可见性超时设为 2 秒")
	msgs, err := consumer.Pull(ctx, 1, 2*time.Second)
	if err != nil {
		log.Printf("拉取消息失败: %v", err)
		return
	}
	if len(msgs) == 0 {
		fmt.Println("  没拿到消息")
		return
	}
	taskA := msgs[0]
	fmt.Printf("  got: %q (id=%s)\n", string(taskA.Payload), taskA.ID[:8])

	// 另一个消费者来拉，只能拿到 task-B
	fmt.Println("\n[2] consumer-2 再来拉，这时 task-A 应该还不可见")
	consumer2 := c.NewConsumer("sub-vt")
	msgs2, err := consumer2.Pull(ctx, 1, 5*time.Second)
	if err != nil {
		log.Printf("拉取消息失败: %v", err)
		return
	}
	if len(msgs2) > 0 {
		fmt.Printf("  拿到: %q（符合预期，task-A 还藏着）\n", string(msgs2[0].Payload))
		if err := consumer2.Ack(ctx, msgs2[0].ID); err != nil {
			log.Printf("确认消息失败: %v", err)
			return
		}
	}

	// 到期前续一下，避免 task-A 被重新投递
	fmt.Println("\n[3] consumer-1 给 task-A 再续 10 秒")
	if err := consumer.ExtendAck(ctx, 10*time.Second, taskA.ID); err != nil {
		log.Printf("续期失败: %v", err)
		return
	}
	fmt.Println("  续期成功")

	// 原来的 2 秒过去后，task-A 仍然不应该被别人拿到
	fmt.Println("\n[4] 等 2.5 秒，看看原来的超时过去后会不会被别人拿到")
	time.Sleep(2500 * time.Millisecond)
	msgs3, err := consumer2.Pull(ctx, 1, 5*time.Second)
	if err != nil {
		log.Printf("拉取消息失败: %v", err)
		return
	}
	if len(msgs3) == 0 {
		fmt.Println("  还是拿不到，说明续期生效了")
	} else {
		fmt.Printf("  拿到: %q（这就不对了）\n", string(msgs3[0].Payload))
	}

	// ACK 以后，这条消息就算处理完了
	fmt.Println("\n[5] consumer-1 ACK task-A，消息处理完成")
	if err := consumer.Ack(ctx, taskA.ID); err != nil {
		log.Printf("确认消息失败: %v", err)
		return
	}

	// 再看一下队列里还剩多少
	msgs4, err := consumer2.Pull(ctx, 10, 0)
	if err != nil {
		log.Printf("拉取消息失败: %v", err)
		return
	}
	fmt.Printf("\n[6] 队列里还剩 %d 条消息\n", len(msgs4))
}

// ═══════════════════════════════════════════════════════════════════════════
// 示例 5：按 ID 查消息
// ═══════════════════════════════════════════════════════════════════════════

func demoGetMessage(ctx context.Context, c *mqclient.Client) {
	fmt.Println("\n━━━ 示例 5：按 ID 查消息 ━━━")

	cleanup, err := setupDemoQueue(ctx, c, "lookup-topic", "sub-lookup")
	if err != nil {
		log.Print(err)
		return
	}
	defer cleanup()

	producer := c.NewProducer("lookup-topic")
	id1, err := producer.Send(ctx, []byte("traceable-msg"), map[string]string{"env": "test"})
	if err != nil {
		log.Printf("发送消息失败: %v", err)
		return
	}
	fmt.Printf("[>] 已发送消息 id=%s\n", id1[:8])

	// 先消费并 ACK
	consumer := c.NewConsumer("sub-lookup")
	time.Sleep(200 * time.Millisecond)
	msgs, err := consumer.Pull(ctx, 1, 10*time.Second)
	if err != nil {
		log.Printf("拉取消息失败: %v", err)
		return
	}
	if len(msgs) > 0 {
		if err := consumer.Ack(ctx, msgs[0].ID); err != nil {
			log.Printf("确认消息失败: %v", err)
			return
		}
		fmt.Printf("[*] 已消费并 ACK 消息 %s\n", msgs[0].ID[:8])
	}

	// ACK 之后再按 ID 查，应该还是能查到
	fmt.Println("\n[1] ACK 之后再查一次，消息应该还在存储里")
	msg, err := c.GetMessage(ctx, id1)
	if err != nil {
		fmt.Printf("  出错了: %v\n", err)
	} else {
		fmt.Printf("  查到了: id=%s payload=%q topic=%s attrs=%v\n",
			msg.ID[:8], string(msg.Payload), msg.Topic, msg.Attributes)
	}

	// 再试一个不存在的 ID
	fmt.Println("\n[2] 再查一个不存在的 ID，应该会报错")
	_, err = c.GetMessage(ctx, "non-existent-id")
	if err != nil {
		fmt.Printf("  预期中的报错: %v\n", err)
	}
}
