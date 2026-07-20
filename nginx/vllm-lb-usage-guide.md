# vLLM 负载均衡服务使用文档

## 📋 服务概览

本文档说明如何通过 Nginx 负载均衡访问部署在同一服务器上的两个 vLLM 模型服务节点。

### 架构信息

```
客户端请求
    ↓
Nginx (端口: 32775)
    ↓ (轮询负载均衡)
    ├─→ vLLM Node 1 (127.0.0.1:10004)
    └─→ vLLM Node 2 (127.0.0.1:10005)
```

### 服务配置

- **负载均衡地址**: `http://服务器IP:32775` 或 `http://vllm.local:32775`
- **后端节点1**: 127.0.0.1:10004 (GPU1,2)
- **后端节点2**: 127.0.0.1:10005 (GPU3,4)
- **模型名称**: `DeepSeek-V3___2-Exp-AWQ`
- **实际模型**: Qwen2.5-72B-Instruct
- **API Key**: `your-api-key`
- **负载算法**: 轮询 (Round Robin)
- **健康检查**: 自动故障节点摘除

---

## 🌐 域名访问配置

### 方案1: 本地hosts配置（推荐用于测试）

**Linux/Mac 服务器端配置**:
```bash
# 编辑hosts文件
sudo nano /etc/hosts

# 添加以下行
127.0.0.1  vllm.local
127.0.0.1  qwen2.5-lb.ai
```

**Windows 客户端配置** (管理员权限):
```powershell
# 编辑 C:\Windows\System32\drivers\etc\hosts
# 添加（替换为实际服务器IP）
127.0.0.1  vllm.local
127.0.0.1  qwen2.5-lb.ai
```

### 方案2: 内网DNS配置（推荐用于生产）

#### 2.1 确定DNS服务器类型

首先查看你的DNS服务器地址：
```powershell
# Windows
ipconfig /all | findstr /i "dns"

# Linux
cat /etc/resolv.conf
```

#### 2.2 Windows DNS Server配置

如果内网使用Windows Server作为DNS服务器：

1. **登录DNS服务器**（需要管理员权限）
   - 使用远程桌面连接到DNS服务器

2. **打开DNS管理器**
   ```
   开始菜单 → 管理工具 → DNS
   或者运行: dnsmgmt.msc
   ```

3. **添加A记录**
   - 展开服务器名称 → 正向查找区域
   - 右键点击对应的域（如 `local`） → 新建主机(A或AAAA)
   - 填写信息：
     ```
     名称: vllm
     完全限定的域名(FQDN): vllm.local
     IP地址: 127.0.0.1
     ☑ 创建相关的指针(PTR)记录（可选）
     ```
   - 点击"添加主机"
   - 重复添加 `qwen2.5-lb` 记录

4. **验证配置**
   ```powershell
   nslookup vllm.local
   ping vllm.local
   ```

#### 2.3 Linux BIND DNS配置

如果使用BIND作为DNS服务器：

1. **SSH连接到DNS服务器**
   ```bash
   ssh admin@DNS服务器IP
   ```

2. **编辑正向区域文件**
   ```bash
   # 找到你的区域文件，通常在以下位置：
   sudo nano /etc/bind/zones/db.local
   # 或者
   sudo nano /var/named/local.zone
   ```

3. **添加A记录**
   ```bind
   ; 在文件末尾添加
   vllm    IN  A   127.0.0.1
   qwen2.5-lb      IN  A   127.0.0.1
   
   ; 或者使用完整域名
   vllm.local.    IN  A   127.0.0.1
   qwen2.5-lb.ai.         IN  A   127.0.0.1
   ```

4. **更新序列号**（重要！）
   ```bind
   ; 找到SOA记录，增加序列号
   @   IN  SOA ns1.local. admin.local. (
           2025112901  ; Serial (格式: YYYYMMDDNN)，每次修改+1
           ...
   )
   ```

5. **检查配置并重启**
   ```bash
   # 检查配置语法
   sudo named-checkconf
   sudo named-checkzone local /etc/bind/zones/db.local
   
   # 重启BIND服务
   sudo systemctl restart bind9      # Debian/Ubuntu
   sudo systemctl restart named      # CentOS/RHEL
   
   # 查看状态
   sudo systemctl status bind9
   ```

6. **验证**
   ```bash
   dig @localhost vllm.local
   nslookup vllm.local
   ```

#### 2.4 dnsmasq配置（轻量级DNS）

如果使用dnsmasq（常见于OpenWrt路由器、树莓派等）：

1. **编辑dnsmasq配置**
   ```bash
   sudo nano /etc/dnsmasq.conf
   # 或者
   sudo nano /etc/dnsmasq.d/custom.conf
   ```

2. **添加主机记录**
   ```conf
   # 添加静态DNS记录
   address=/vllm.local/127.0.0.1
   address=/qwen2.5-lb.ai/127.0.0.1
   ```

3. **重启dnsmasq**
   ```bash
   sudo systemctl restart dnsmasq
   sudo systemctl status dnsmasq
   ```

#### 2.5 路由器DNS配置

如果你的路由器支持自定义DNS记录（如华为、TP-Link、小米路由器）：

1. **登录路由器管理界面**
   - 浏览器访问: `http://192.168.1.1` 或 `http://192.168.0.1`
   - 输入管理员账号密码

2. **找到DNS设置**
   - 位置可能在：
     - "高级设置" → "DHCP服务器" → "静态DNS"
     - "网络设置" → "DNS设置"
     - "DHCP/DNS" → "静态地址分配"

3. **添加主机映射**
   ```
   主机名: vllm.local
   IP地址: 127.0.0.1
   
   主机名: qwen2.5-lb.ai
   IP地址: 127.0.0.1
   ```

4. **保存并重启路由器**（部分型号需要）

#### 2.6 配置生效验证

无论使用哪种方法，配置完成后进行验证：

```bash
# Windows
nslookup vllm.local
ping vllm.local

# Linux/Mac
dig vllm.local
host vllm.local
ping vllm.local

# 测试API访问
curl http://vllm.local:32775/health
```

**如果解析失败**：
```bash
# 清除DNS缓存
# Windows
ipconfig /flushdns

# Linux
sudo systemd-resolve --flush-caches  # systemd-resolved
sudo nscd -i hosts                    # nscd

# Mac
sudo dscacheutil -flushcache
```

### 方案3: 公网域名（需要域名和公网IP）

如果有公网域名（如 `vllm.example.com`），需要：
1. 在域名DNS服务商添加A记录指向公网IP
2. 修改nginx配置的 `server_name`
3. 配置防火墙/安全组开放32775端口

---

## 🚀 快速开始

### 1. 验证服务状态

```bash
# 健康检查
curl http://localhost:32775/health
# 预期输出: healthy

# 查看可用模型
curl -H "Authorization: Bearer your-api-key" \
     http://localhost:32775/v1/models
```

### 2. 基础聊天请求

```bash
curl -X POST http://localhost:32775/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer your-api-key" \
  -d '{
    "model": "DeepSeek-V3___2-Exp-AWQ",
    "messages": [
      {"role": "system", "content": "你是一个有帮助的AI助手。"},
      {"role": "user", "content": "你好，请介绍一下自己"}
    ],
    "temperature": 0.7,
    "max_tokens": 200
  }'
```

### 3. 使用域名访问

```bash
# 配置hosts后使用域名
curl -X POST http://vllm.local:32775/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer your-api-key" \
  -d '{
    "model": "DeepSeek-V3___2-Exp-AWQ",
    "messages": [{"role": "user", "content": "你好"}],
    "max_tokens": 100
  }'
```

---

## 💻 编程语言调用示例

### Python (OpenAI SDK)

```python
from openai import OpenAI

# 初始化客户端
client = OpenAI(
    api_key="your-api-key",
    base_url="http://vllm.local:32775/v1"  # 或使用 http://服务器IP:32775/v1
)

# 聊天请求
response = client.chat.completions.create(
    model="DeepSeek-V3___2-Exp-AWQ",
    messages=[
        {"role": "system", "content": "你是一个有帮助的AI助手。"},
        {"role": "user", "content": "解释一下什么是负载均衡？"}
    ],
    temperature=0.7,
    max_tokens=500
)

print(response.choices[0].message.content)
```

### Python (流式输出)

```python
from openai import OpenAI

client = OpenAI(
    api_key="your-api-key",
    base_url="http://vllm.local:32775/v1"
)

# 流式聊天
stream = client.chat.completions.create(
    model="DeepSeek-V3___2-Exp-AWQ",
    messages=[{"role": "user", "content": "写一首关于负载均衡的诗"}],
    temperature=0.8,
    max_tokens=300,
    stream=True  # 启用流式输出
)

for chunk in stream:
    if chunk.choices[0].delta.content:
        print(chunk.choices[0].delta.content, end="", flush=True)
```

### Python (requests库)

```python
import requests
import json

url = "http://vllm.local:32775/v1/chat/completions"
headers = {
    "Content-Type": "application/json",
    "Authorization": "Bearer your-api-key"
}
data = {
    "model": "DeepSeek-V3___2-Exp-AWQ",
    "messages": [
        {"role": "user", "content": "你好"}
    ],
    "temperature": 0.7,
    "max_tokens": 200
}

response = requests.post(url, headers=headers, json=data)
result = response.json()
print(result['choices'][0]['message']['content'])
```

### JavaScript (Node.js)

```javascript
import OpenAI from 'openai';

const client = new OpenAI({
  apiKey: 'your-api-key',
  baseURL: 'http://vllm.local:32775/v1'
});

async function chat() {
  const completion = await client.chat.completions.create({
    model: 'DeepSeek-V3___2-Exp-AWQ',
    messages: [
      { role: 'system', content: '你是一个有帮助的AI助手。' },
      { role: 'user', content: '你好，请介绍一下自己' }
    ],
    temperature: 0.7,
    max_tokens: 200
  });

  console.log(completion.choices[0].message.content);
}

chat();
```

### JavaScript (fetch API)

```javascript
async function callAPI() {
  const response = await fetch('http://vllm.local:32775/v1/chat/completions', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': 'Bearer your-api-key'
    },
    body: JSON.stringify({
      model: 'DeepSeek-V3___2-Exp-AWQ',
      messages: [
        { role: 'user', content: '你好' }
      ],
      temperature: 0.7,
      max_tokens: 200
    })
  });

  const data = await response.json();
  console.log(data.choices[0].message.content);
}

callAPI();
```

### Java (Spring Boot)

```java
import org.springframework.http.*;
import org.springframework.web.client.RestTemplate;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;

public class VLLMClient {
    private static final String API_URL = "http://vllm.local:32775/v1/chat/completions";
    private static final String API_KEY = "your-api-key";

    public static void main(String[] args) throws Exception {
        RestTemplate restTemplate = new RestTemplate();
        
        // 构建请求
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Authorization", "Bearer " + API_KEY);
        
        Map<String, Object> requestBody = new HashMap<>();
        requestBody.put("model", "DeepSeek-V3___2-Exp-AWQ");
        requestBody.put("messages", Arrays.asList(
            Map.of("role", "user", "content", "你好")
        ));
        requestBody.put("temperature", 0.7);
        requestBody.put("max_tokens", 200);
        
        HttpEntity<Map<String, Object>> request = new HttpEntity<>(requestBody, headers);
        
        // 发送请求
        ResponseEntity<String> response = restTemplate.postForEntity(API_URL, request, String.class);
        
        // 解析响应
        ObjectMapper mapper = new ObjectMapper();
        Map<String, Object> result = mapper.readValue(response.getBody(), Map.class);
        System.out.println(result);
    }
}
```

### Go

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io/ioutil"
    "net/http"
)

type Message struct {
    Role    string `json:"role"`
    Content string `json:"content"`
}

type ChatRequest struct {
    Model      string    `json:"model"`
    Messages   []Message `json:"messages"`
    Temperature float64  `json:"temperature"`
    MaxTokens  int       `json:"max_tokens"`
}

func main() {
    url := "http://vllm.local:32775/v1/chat/completions"
    apiKey := "your-api-key"

    reqBody := ChatRequest{
        Model: "DeepSeek-V3___2-Exp-AWQ",
        Messages: []Message{
            {Role: "user", Content: "你好"},
        },
        Temperature: 0.7,
        MaxTokens:  200,
    }

    jsonData, _ := json.Marshal(reqBody)

    req, _ := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
    req.Header.Set("Content-Type", "application/json")
    req.Header.Set("Authorization", "Bearer "+apiKey)

    client := &http.Client{}
    resp, _ := client.Do(req)
    defer resp.Body.Close()

    body, _ := ioutil.ReadAll(resp.Body)
    fmt.Println(string(body))
}
```

---

## 🔧 API 端点说明

### 1. 聊天补全 (Chat Completions)

**端点**: `POST /v1/chat/completions`

**请求参数**:
```json
{
  "model": "DeepSeek-V3___2-Exp-AWQ",
  "messages": [
    {"role": "system", "content": "系统提示词"},
    {"role": "user", "content": "用户问题"}
  ],
  "temperature": 0.7,        // 温度 (0-2)，越高越随机
  "top_p": 0.9,              // 核采样，控制多样性
  "max_tokens": 2000,        // 最大生成token数
  "stream": false,           // 是否流式输出
  "presence_penalty": 0,     // 存在惩罚
  "frequency_penalty": 0,    // 频率惩罚
  "n": 1,                    // 生成结果数量
  "stop": null               // 停止词
}
```

**响应示例**:
```json
{
  "id": "chatcmpl-xxx",
  "object": "chat.completion",
  "created": 1764262230,
  "model": "DeepSeek-V3___2-Exp-AWQ",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "模型的回复内容"
      },
      "finish_reason": "stop"
    }
  ],
  "usage": {
    "prompt_tokens": 10,
    "completion_tokens": 20,
    "total_tokens": 30
  }
}
```

### 2. 模型列表 (List Models)

**端点**: `GET /v1/models`

```bash
curl -H "Authorization: Bearer your-api-key" \
     http://vllm.local:32775/v1/models
```

### 3. 健康检查 (Health Check)

**端点**: `GET /health`

```bash
curl http://vllm.local:32775/health
```

---

## 📊 负载均衡特性

### 自动故障转移

- **健康检查**: 每个节点最多允许3次失败
- **超时设置**: 30秒内失败3次，节点自动摘除
- **自动恢复**: 摘除后30秒自动尝试恢复

### 连接优化

- **连接池**: 保持32个长连接
- **连接复用**: 减少TCP握手开销
- **超时配置**: 
  - 连接超时: 60秒
  - 发送超时: 300秒
  - 读取超时: 300秒

### 流式输出支持

- 关闭缓冲，支持SSE流式响应
- 适合实时聊天应用

---

## 🛠️ 高级配置示例

### 1. 使用工具调用 (Function Calling)

```python
from openai import OpenAI

client = OpenAI(
    api_key="your-api-key",
    base_url="http://vllm.local:32775/v1"
)

tools = [
    {
        "type": "function",
        "function": {
            "name": "get_weather",
            "description": "获取指定城市的天气信息",
            "parameters": {
                "type": "object",
                "properties": {
                    "city": {
                        "type": "string",
                        "description": "城市名称"
                    }
                },
                "required": ["city"]
            }
        }
    }
]

response = client.chat.completions.create(
    model="DeepSeek-V3___2-Exp-AWQ",
    messages=[{"role": "user", "content": "北京的天气怎么样？"}],
    tools=tools,
    tool_choice="auto"
)

print(response.choices[0].message)
```

### 2. 批量请求

```python
import asyncio
from openai import AsyncOpenAI

async def batch_chat():
    client = AsyncOpenAI(
        api_key="your-api-key",
        base_url="http://vllm.local:32775/v1"
    )
    
    questions = [
        "什么是人工智能？",
        "解释一下机器学习",
        "深度学习的应用有哪些？"
    ]
    
    tasks = []
    for q in questions:
        task = client.chat.completions.create(
            model="DeepSeek-V3___2-Exp-AWQ",
            messages=[{"role": "user", "content": q}],
            max_tokens=200
        )
        tasks.append(task)
    
    results = await asyncio.gather(*tasks)
    
    for i, result in enumerate(results):
        print(f"Q{i+1}: {questions[i]}")
        print(f"A{i+1}: {result.choices[0].message.content}\n")

asyncio.run(batch_chat())
```

### 3. 多轮对话

```python
from openai import OpenAI

client = OpenAI(
    api_key="your-api-key",
    base_url="http://vllm.local:32775/v1"
)

# 维护对话历史
conversation_history = [
    {"role": "system", "content": "你是一个有帮助的AI助手。"}
]

def chat(user_message):
    conversation_history.append({"role": "user", "content": user_message})
    
    response = client.chat.completions.create(
        model="DeepSeek-V3___2-Exp-AWQ",
        messages=conversation_history,
        temperature=0.7,
        max_tokens=500
    )
    
    assistant_message = response.choices[0].message.content
    conversation_history.append({"role": "assistant", "content": assistant_message})
    
    return assistant_message

# 多轮对话示例
print(chat("你好，我想了解负载均衡"))
print(chat("它有哪些常见的算法？"))
print(chat("轮询算法的优缺点是什么？"))
```

---

## 🔍 监控与调试

### 查看nginx日志

```bash
# 实时查看访问日志
tail -f /www/wwwlogs/qwen-vllm-lb.access.log

# 查看错误日志
tail -f /www/wwwlogs/qwen-vllm-lb.error.log

# 统计请求数
cat /www/wwwlogs/qwen-vllm-lb.access.log | wc -l

# 查看状态码分布
awk '{print $9}' /www/wwwlogs/qwen-vllm-lb.access.log | sort | uniq -c
```

### 查看后端服务日志

```bash
# 查看节点1日志
tail -f ~/Qwen2.5-72B-GPU12-10004.log

# 查看节点2日志
tail -f ~/Qwen2.5-72B-GPU34-10005.log

# 同时监控两个节点
tail -f ~/Qwen2.5-72B-GPU12-10004.log ~/Qwen2.5-72B-GPU34-10005.log
```

### 验证负载均衡

```bash
# 发送多个请求，观察日志中的请求分布
for i in {1..20}; do
  curl -s -H "Authorization: Bearer your-api-key" \
       http://vllm.local:32775/v1/models > /dev/null
  echo "Request $i sent"
  sleep 0.2
done

# 检查后端服务状态
netstat -tlnp | grep -E '10004|10005'

# 检查nginx进程
ps aux | grep nginx

# 检查nginx监听端口
sudo netstat -tlnp | grep 32775
```

### 性能测试

```bash
# 使用 ab (Apache Bench) 进行压力测试
ab -n 100 -c 10 \
   -H "Authorization: Bearer your-api-key" \
   http://vllm.local:32775/v1/models

# 使用 wrk 进行性能测试
wrk -t4 -c100 -d30s \
    -H "Authorization: Bearer your-api-key" \
    http://vllm.local:32775/v1/models
```

---

## 🚨 故障排查

### 常见问题

#### 1. 连接被拒绝 (Connection refused)

```bash
# 检查nginx是否运行
sudo systemctl status nginx

# 检查端口是否监听
sudo netstat -tlnp | grep 32775

# 检查防火墙
sudo ufw status
sudo ufw allow 32775/tcp
```

#### 2. 401 Unauthorized

```bash
# 确认API Key正确
curl -H "Authorization: Bearer your-api-key" \
     http://vllm.local:32775/v1/models
```

#### 3. 502 Bad Gateway

```bash
# 检查后端服务是否运行
netstat -tlnp | grep -E '10004|10005'
ps aux | grep vllm

# 查看nginx错误日志
tail -50 /www/wwwlogs/qwen-vllm-lb.error.log

# 重启后端服务（如果需要）
# 查看启动命令，重新启动
```

#### 4. 504 Gateway Timeout

可能是请求处理时间过长，检查：
- 模型推理是否正常
- GPU资源是否充足
- 是否有大量并发请求

#### 5. 域名无法解析

```bash
# 测试域名解析
ping vllm.local

# 检查hosts配置
cat /etc/hosts | grep qwen

# 使用IP直接访问测试
curl http://服务器IP:32775/health
```

---

## 📈 性能优化建议

### 1. 增加后端节点

如果有更多GPU资源，可以启动更多vLLM实例：

```bash
# 在nginx配置中添加更多节点
upstream qwen_backend {
    server 127.0.0.1:10004 weight=1;
    server 127.0.0.1:10005 weight=1;
    server 127.0.0.1:10006 weight=1;  # 新增节点
    server 127.0.0.1:10007 weight=1;  # 新增节点
    keepalive 32;
}
```

### 2. 调整负载均衡算法

```nginx
# 最少连接算法（适合长连接场景）
upstream qwen_backend {
    least_conn;
    server 127.0.0.1:10004;
    server 127.0.0.1:10005;
}

# IP哈希算法（同一客户端固定到同一节点）
upstream qwen_backend {
    ip_hash;
    server 127.0.0.1:10004;
    server 127.0.0.1:10005;
}
```

### 3. 增加连接池大小

```nginx
upstream qwen_backend {
    server 127.0.0.1:10004;
    server 127.0.0.1:10005;
    
    keepalive 64;           # 增加到64
    keepalive_requests 200; # 增加到200
}
```

### 4. 客户端批量请求

使用异步并发可以提高吞吐量，参考前面的批量请求示例。

---

## 🔐 安全建议

### 1. 更换API Key

```bash
# 在vLLM启动命令中修改 --api-key
# 然后重启服务并更新客户端代码
```

### 2. 添加IP白名单

```nginx
# 在nginx配置中添加
location / {
    # 只允许特定IP访问
    allow 192.168.0.0/16;
    allow 10.0.0.0/8;
    deny all;
    
    proxy_pass http://qwen_backend;
    # ... 其他配置
}
```

### 3. 启用HTTPS（推荐）

```nginx
server {
    listen 32775 ssl;
    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;
    
    # ... 其他配置
}
```

### 4. 限流保护

```nginx
# 限制每个IP的请求速率
limit_req_zone $binary_remote_addr zone=api_limit:10m rate=10r/s;

location / {
    limit_req zone=api_limit burst=20 nodelay;
    proxy_pass http://qwen_backend;
    # ... 其他配置
}
```

---

## 📞 技术支持

### 配置文件位置

- **Nginx配置**: `/www/server/panel/vhost/nginx/qwen-vllm-lb.conf`
- **访问日志**: `/www/wwwlogs/qwen-vllm-lb.access.log`
- **错误日志**: `/www/wwwlogs/qwen-vllm-lb.error.log`
- **后端日志1**: `~/Qwen2.5-72B-GPU12-10004.log`
- **后端日志2**: `~/Qwen2.5-72B-GPU34-10005.log`

### 重启服务

```bash
# 重载nginx配置（不中断服务）
sudo nginx -s reload

# 重启nginx
sudo systemctl restart nginx

# 查看nginx状态
sudo systemctl status nginx
```

### 相关命令

```bash
# 测试nginx配置
sudo nginx -t

# 查看nginx版本
nginx -v

# 查看所有监听端口
sudo netstat -tlnp

# 查看vLLM进程
ps aux | grep vllm
```

---

## 📝 更新日志

- **2025-11-28**: 初始版本，配置双节点负载均衡
- 模型: Qwen2.5-72B-Instruct
- 端口: 32775 (对外), 10004/10005 (后端)
- 负载算法: 轮询 (Round Robin)

---

## 🎯 快速参考

### 基础URL
```
本地: http://localhost:32775
域名: http://vllm.local:32775
外网: http://服务器IP:32775
```

### API Key
```
your-api-key
```

### 模型名称
```
DeepSeek-V3___2-Exp-AWQ
```

### 测试命令
```bash
# 健康检查
curl http://localhost:32775/health

# 查看模型
curl -H "Authorization: Bearer your-api-key" \
     http://localhost:32775/v1/models

# 聊天测试
curl -X POST http://localhost:32775/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer your-api-key" \
  -d '{"model":"DeepSeek-V3___2-Exp-AWQ","messages":[{"role":"user","content":"你好"}],"max_tokens":100}'
```

---

**文档版本**: v1.0  
**更新日期**: 2025-11-28  
**维护者**: 运维团队
