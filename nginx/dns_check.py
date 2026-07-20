"""域名解析诊断脚本"""
import socket
import requests
import subprocess
import os

print("=" * 60)
print("域名解析诊断工具")
print("=" * 60)

# 配置
DOMAIN = "vllm.local"
EXPECTED_IP = "127.0.0.1"
PORT = 32775

# 测试1: 检查hosts文件
print(f"\n[TEST 1] 检查hosts文件")
hosts_path = r"C:\Windows\System32\drivers\etc\hosts"
try:
    with open(hosts_path, 'r', encoding='utf-8') as f:
        content = f.read()
        if DOMAIN in content:
            print(f"[OK] hosts文件包含 {DOMAIN}")
            # 显示相关行
            for line in content.split('\n'):
                if DOMAIN in line and not line.strip().startswith('#'):
                    print(f"     配置: {line.strip()}")
        else:
            print(f"[FAIL] hosts文件不包含 {DOMAIN}")
            print(f"[建议] 以管理员身份编辑 {hosts_path}")
            print(f"[建议] 添加行: {EXPECTED_IP}  {DOMAIN}")
except PermissionError:
    print(f"[WARN] 无权限读取hosts文件")
except Exception as e:
    print(f"[ERROR] 读取hosts文件失败: {e}")

# 测试2: DNS解析测试
print(f"\n[TEST 2] DNS解析测试")
try:
    ip = socket.gethostbyname(DOMAIN)
    if ip == EXPECTED_IP:
        print(f"[OK] {DOMAIN} 解析到 {ip}")
    else:
        print(f"[WARN] {DOMAIN} 解析到 {ip}，期望 {EXPECTED_IP}")
except socket.gaierror:
    print(f"[FAIL] 无法解析 {DOMAIN}")
    print(f"[建议] 检查hosts文件配置或DNS设置")
except Exception as e:
    print(f"[ERROR] DNS解析失败: {e}")

# 测试3: 使用IP直接访问
print(f"\n[TEST 3] 使用IP地址访问")
try:
    response = requests.get(f"http://{EXPECTED_IP}:{PORT}/health", timeout=5)
    if response.status_code == 200:
        print(f"[OK] IP访问成功: {EXPECTED_IP}:{PORT}")
        print(f"     响应: {response.text.strip()}")
    else:
        print(f"[FAIL] IP访问失败，状态码: {response.status_code}")
except Exception as e:
    print(f"[FAIL] IP访问失败: {e}")

# 测试4: 使用域名访问
print(f"\n[TEST 4] 使用域名访问")
try:
    response = requests.get(f"http://{DOMAIN}:{PORT}/health", timeout=5)
    if response.status_code == 200:
        print(f"[OK] 域名访问成功: {DOMAIN}:{PORT}")
        print(f"     响应: {response.text.strip()}")
    else:
        print(f"[FAIL] 域名访问失败，状态码: {response.status_code}")
except requests.exceptions.ConnectionError as e:
    print(f"[FAIL] 域名访问失败: 连接错误")
    print(f"[提示] 域名无法解析或解析到错误的IP")
except Exception as e:
    print(f"[FAIL] 域名访问失败: {e}")

# 测试5: Ping测试
print(f"\n[TEST 5] Ping测试")
try:
    result = subprocess.run(['ping', '-n', '1', DOMAIN], 
                          capture_output=True, text=True, timeout=5)
    if result.returncode == 0:
        print(f"[OK] ping {DOMAIN} 成功")
        # 提取IP地址
        for line in result.stdout.split('\n'):
            if 'Reply from' in line or '来自' in line:
                print(f"     {line.strip()}")
    else:
        print(f"[FAIL] ping {DOMAIN} 失败")
        print(f"[提示] 域名无法解析")
except subprocess.TimeoutExpired:
    print(f"[FAIL] ping超时")
except Exception as e:
    print(f"[ERROR] ping测试失败: {e}")

# 总结和建议
print("\n" + "=" * 60)
print("诊断总结与建议")
print("=" * 60)

print("\n如果域名解析失败，请按以下步骤操作：")
print("1. 以管理员身份运行记事本")
print(f"2. 打开文件: {hosts_path}")
print(f"3. 在文件末尾添加: {EXPECTED_IP}  {DOMAIN}")
print("4. 保存文件")
print("5. 在PowerShell中执行: ipconfig /flushdns")
print("6. 重新运行此诊断脚本")

print("\n手动测试命令：")
print(f"  ping {DOMAIN}")
print(f"  curl http://{DOMAIN}:{PORT}/health")
