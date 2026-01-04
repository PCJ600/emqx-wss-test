package main

import (
	"flag"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	MQTT "github.com/eclipse/paho.mqtt.golang"
)

// 消息接收回调
var msgHandler MQTT.MessageHandler = func(client MQTT.Client, msg MQTT.Message) {
	fmt.Printf("\n【收到消息】\n主题: %s\n消息大小: %d 字节\n", msg.Topic(), len(msg.Payload()))
	// 如需打印消息内容，取消下面注释（大消息会刷屏）
	// fmt.Printf("消息内容: %s\n", string(msg.Payload()))
}

func main() {
	// 命令行参数
	var (
		broker   = flag.String("broker", "wss://mqtt.lanniu.top:8084/mqtt", "MQTT Broker 地址")
		topic    = flag.String("topic", "test/wss/single", "订阅的主题")
		username = flag.String("username", "", "MQTT用户名")
		password = flag.String("password", "", "MQTT密码")
		qos      = flag.Int("qos", 0, "QoS级别(0/1/2)")
		skipTLS  = flag.Bool("skip-tls", true, "跳过TLS证书校验")
	)
	flag.Parse()

	// MQTT 客户端配置
	opts := MQTT.NewClientOptions()
	opts.AddBroker(*broker)
	opts.SetClientID(fmt.Sprintf("subscriber-%d", time.Now().UnixNano())) // 唯一ClientID
	opts.SetUsername(*username)
	opts.SetPassword(*password)
	opts.SetCleanSession(true)
	opts.SetConnectTimeout(10 * time.Second)
	opts.SetDefaultPublishHandler(msgHandler) // 默认消息处理回调

	// WSS 跳过TLS校验
	if *skipTLS && len(*broker) > 5 && (*broker)[:5] == "wss://" {
		opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: true})
	}

	// 创建并连接客户端
	client := MQTT.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		fmt.Printf("连接Broker失败: %v\n", token.Error())
		os.Exit(1)
	}
	fmt.Printf("连接Broker成功，开始订阅主题: %s\n", *topic)

	// 订阅主题
	if token := client.Subscribe(*topic, byte(*qos), nil); token.Wait() && token.Error() != nil {
		fmt.Printf("订阅失败: %v\n", token.Error())
		client.Disconnect(250)
		os.Exit(1)
	}

	// 阻塞等待（按Ctrl+C退出）
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	// 取消订阅+断开连接
	client.Unsubscribe(*topic)
	client.Disconnect(250)
	fmt.Println("\n已退出订阅，断开连接")
}
