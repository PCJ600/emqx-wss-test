package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	MQTT "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid" // 引入UUID库
)

// 全局统计
var (
	pubSuccessCount int64
	pubFailCount    int64
)

func main() {
	// 命令行参数（极简版）
	var (
		broker     = flag.String("broker", "wss://mqtt.lanniu.top:8084/mqtt", "MQTT Broker地址")
		topic      = flag.String("topic", "test/wss/single", "发送主题")
		interval   = flag.Int("interval", 1, "发送间隔(秒)，默认1秒1条")
		msgSize    = flag.Int("size", 1*1024, "消息大小(字节)，默认1KB")
		username   = flag.String("username", "", "MQTT用户名")
		password   = flag.String("password", "", "MQTT密码")
		qos        = flag.Int("qos", 0, "QoS级别(0/1/2)")
		skipTLS    = flag.Bool("skip-tls", true, "跳过TLS证书校验(WSS必选)")
		keepalive  = flag.Int("keepalive", 60, "保活时间(秒)，默认60")
	)
	flag.Parse()

	// 参数校验
	if *interval <= 0 || *msgSize <= 0 || *keepalive <= 0 {
		fmt.Println("参数错误：interval/msgSize/keepalive必须大于0")
		return
	}

	// 初始化
	rand.Seed(time.Now().UnixNano())
	msgPayload := genFixedSizePayload(*msgSize)
	// 生成绝对唯一的ClientID（UUID+前缀，杜绝重复）
	clientID := fmt.Sprintf("single-publisher-%s", uuid.NewString())

	fmt.Printf("=== 单进程MQTT发布配置 ===\nBroker: %s\n主题: %s\n发送间隔: %d秒\n消息大小: %dKB\n保活时间: %d秒\nClientID: %s\n",
		*broker, *topic, *interval, *msgSize/1024, *keepalive, clientID)
	fmt.Println("=== 开始建立连接 ===")

	// 1. 建立单MQTT客户端连接（仅1次）
	client, err := createMQTTClient(clientID, *broker, *username, *password, *skipTLS, *keepalive)
	if err != nil {
		fmt.Printf("❌ 连接失败: %v\n", err)
		return
	}
	// 退出时断开连接并打印统计
	defer func() {
		client.Disconnect(250)
		fmt.Println("\n=== 发布结束，断开连接 ===")
		fmt.Printf("📊 总发布成功: %d | 总发布失败: %d\n", pubSuccessCount, pubFailCount)
	}()
	fmt.Printf("✅ 连接成功（ClientID: %s），开始按间隔发布消息（按Ctrl+C停止）\n", clientID)

	// 2. 单进程循环发布（严格按间隔发送，1秒1条）
	ticker := time.NewTicker(time.Duration(*interval) * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		// 发布消息（5秒超时保护，避免卡死）
		token := client.Publish(*topic, byte(*qos), false, msgPayload)
		token.WaitTimeout(5 * time.Second)

		// 统计并打印结果
		now := time.Now().Format("2006-01-02 15:04:05")
		if token.Error() != nil {
			atomic.AddInt64(&pubFailCount, 1)
			fmt.Printf("[%s] ❌ 发布失败: %v | 累计失败: %d\n", now, token.Error(), pubFailCount)
		} else {
			atomic.AddInt64(&pubSuccessCount, 1)
			fmt.Printf("[%s] ✅ 发布成功 | 累计成功: %d\n", now, pubSuccessCount)
		}
	}
}

// createMQTTClient 创建并连接单MQTT客户端（核心配置）
func createMQTTClient(clientID, broker, username, password string, skipTLS bool, keepalive int) (MQTT.Client, error) {
	opts := MQTT.NewClientOptions()
	opts.AddBroker(broker)
	opts.SetClientID(clientID)       // 使用UUID生成的唯一ClientID
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetCleanSession(true)
	opts.SetConnectTimeout(15 * time.Second)    // 连接超时
	opts.SetMaxReconnectInterval(15 * time.Second) // 最大重连间隔
	opts.SetAutoReconnect(true)                 // 开启自动重连（断连后自动重试）
	opts.SetKeepAlive(time.Duration(keepalive) * time.Second) // 保活心跳
	opts.SetPingTimeout(time.Duration(keepalive*3/2) * time.Second) // 心跳超时（1.5倍保活时间）

	// WSS TLS配置（跳过证书校验，测试环境专用）
	if skipTLS && len(broker) > 5 && broker[:5] == "wss://" {
		opts.SetTLSConfig(&tls.Config{
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS12, // 指定TLS版本，避免兼容问题
		})
	}

	// 创建并连接客户端
	client := MQTT.NewClient(opts)
	token := client.Connect()
	token.Wait() // 等待连接完成
	return client, token.Error()
}

// genFixedSizePayload 生成固定大小的随机字节数组（模拟真实消息）
func genFixedSizePayload(size int) []byte {
	payload := make([]byte, size)
	_, _ = rand.Read(payload) // 填充随机数据，避免全0
	return payload
}
