"""快速连通性测试"""
import requests
import socket

print("="*60)
print("快速连通性诊断")
print("="*60)

# 测试1: TCP连接
print("\n[TEST 1] TCP连接测试")
try:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(3)
    result = sock.connect_ex(('127.0.0.1', 32775))
    sock.close()
    
    if result == 0:
        print("[OK] TCP端口 127.0.0.1:32775 可达")
    else:
        print(f"[FAIL] TCP端口 127.0.0.1:32775 不可达 (错误码: {result})")
except Exception as e:
    print(f"[FAIL] TCP测试异常: {e}")

# 测试2: HTTP健康检查
print("\n[TEST 2] HTTP健康检查")
try:
    print("[>>] 发送HTTP请求到 http://127.0.0.1:32775/health ...")
    response = requests.get("http://127.0.0.1:32775/health", timeout=10)
    print(f"[OK] 状态码: {response.status_code}")
    print(f"[OK] 响应: {response.text}")
except requests.exceptions.Timeout:
    print("[FAIL] 请求超时(10秒)")
    print("[提示] 服务器本地正常，但远程访问超时")
    print("[建议] 检查nginx listen配置是否为 0.0.0.0:32775")
except requests.exceptions.ConnectionError as e:
    print(f"[FAIL] 连接失败: {e}")
    print("[提示] TCP端口可达但HTTP连接被拒绝或中断")
    print("[建议] 1. 检查nginx是否监听外网 2. 检查防火墙规则")
except Exception as e:
    print(f"[FAIL] 请求异常: {e}")

# 测试3: 简单聊天
print("\n[TEST 3] 简单聊天测试")
try:
    url = "http://127.0.0.1:32775/v1/chat/completions"
    headers = {
        "Content-Type": "application/json",
        "Authorization": "Bearer your-api-key"
    }
    data = {
        "model": "DeepSeek-V3___2-Exp-AWQ",
        "messages": [{"role": "user", "content": "你好"}],
        "max_tokens": 50
    }
    
    print("[>>] 发送聊天请求...")
    response = requests.post(url, headers=headers, json=data, timeout=60)
    
    if response.status_code == 200:
        result = response.json()
        content = result['choices'][0]['message']['content']
        print(f"[OK] 状态码: {response.status_code}")
        print(f"[OK] AI回复: {content}")
    else:
        print(f"[FAIL] 状态码: {response.status_code}")
        print(f"[FAIL] 响应: {response.text}")
        
except requests.exceptions.Timeout:
    print("[FAIL] 请求超时(60秒)")
    print("[提示] 模型推理时间较长或网络问题")
except requests.exceptions.ConnectionError as e:
    print(f"[FAIL] 连接失败: {e}")
    print("[提示] 服务端主动断开连接，可能是配置问题")
except Exception as e:
    print(f"[FAIL] 请求异常: {e}")

print("\n" + "="*60)
print("诊断完成")
print("="*60)
