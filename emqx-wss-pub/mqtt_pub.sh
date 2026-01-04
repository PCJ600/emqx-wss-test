#!/bin/bash

# 启动500个./mqtt_pub进程（后台运行，日志可选）
if [ "$1" = "start" ]; then
    echo "开始启动500个mqtt_pub进程..."
    # 循环启动500次，每次后台运行./mqtt_pub
    for i in {1..500}; do
        # 后台运行，日志输出到/dev/null（如需日志，替换为具体文件路径）
        mqtt-pub > /dev/null 2>&1 &
        # 每启动10个休眠0.1秒，避免瞬间创建过多进程
        [ $((i%10)) -eq 0 ] && { echo "已启动$i个进程"; sleep 0.1; }
    done
    echo "500个进程启动完成！当前进程数：$(ps -ef | grep -c '[m]qtt-pub')"

# 停止所有./mqtt_pub进程
elif [ "$1" = "stop" ]; then
    # 强制杀死所有包含./mqtt_pub的进程
    pkill -9 -f "mqtt-pub"
    echo "停止完成！剩余进程数：$(ps -ef | grep -c '[m]qtt-pub')"

# 帮助提示
else
    echo "使用方法："
    echo "  $0 start  - 启动500个./mqtt-pub进程"
    echo "  $0 stop   - 停止所有./mqtt-pub进程"
fi
