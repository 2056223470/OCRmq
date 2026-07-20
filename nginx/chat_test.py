"""
vLLM负载均衡服务 - 对话请求测试脚本

功能：
1. 基础聊天测试
2. 流式输出测试
3. 多轮对话测试
4. 并发请求测试
5. 健康检查和模型查询

使用方法：
python chat_test.py
"""

import requests
import json
import time
from typing import List, Dict
from openai import OpenAI
import asyncio
from openai import AsyncOpenAI


# ==================== 配置信息 ====================
class Config:
    """服务配置"""
    # 根据你的实际情况选择一个URL
    # BASE_URL = "http://vllm.local:32775/v1"  # 域名方式
    # BASE_URL = "http://localhost:32775/v1"  # 本地测试
    BASE_URL = "http://127.0.0.1:32775/v1"  # 直接IP访问
    
    API_KEY = "your-api-key"
    MODEL = "DeepSeek-V3___2-Exp-AWQ"
    
    # 移除/v1后缀用于健康检查
    HEALTH_URL = BASE_URL.replace("/v1", "")


# ==================== 基础功能测试 ====================
def test_health_check():
    """测试健康检查端点"""
    print("\n" + "="*60)
    print("[TEST 1] 健康检查")
    print("="*60)
    
    try:
        response = requests.get(f"{Config.HEALTH_URL}/health", timeout=5)
        print(f"[OK] 状态码: {response.status_code}")
        print(f"[OK] 响应: {response.text}")
        return True
    except Exception as e:
        print(f"[FAIL] 健康检查失败: {e}")
        return False


def test_list_models():
    """测试获取模型列表"""
    print("\n" + "="*60)
    print("[TEST 2] 获取模型列表")
    print("="*60)
    
    try:
        headers = {"Authorization": f"Bearer {Config.API_KEY}"}
        response = requests.get(f"{Config.BASE_URL}/models", headers=headers, timeout=10)
        
        if response.status_code == 200:
            data = response.json()
            print(f"[OK] 状态码: {response.status_code}")
            print(f"[OK] 可用模型数: {len(data.get('data', []))}")
            
            for model in data.get('data', []):
                print(f"   - {model.get('id', 'Unknown')}")
            return True
        else:
            print(f"[FAIL] 获取失败: {response.status_code}")
            print(f"   响应: {response.text}")
            return False
    except Exception as e:
        print(f"[FAIL] 请求失败: {e}")
        return False


def test_basic_chat():
    """测试基础聊天功能 (使用requests)"""
    print("\n" + "="*60)
    print("[TEST 3] 基础聊天 (requests库)")
    print("="*60)
    
    url = f"{Config.BASE_URL}/chat/completions"
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {Config.API_KEY}"
    }
    data = {
        "model": Config.MODEL,
        "messages": [
            {"role": "system", "content": "你是一个有帮助的AI助手。"},
            {"role": "user", "content": "你好，请简单介绍一下你自己，不超过50字。"}
        ],
        "temperature": 0.7,
        "max_tokens": 100
    }
    
    try:
        print("📤 发送请求...")
        start_time = time.time()
        
        response = requests.post(url, headers=headers, json=data, timeout=60)
        
        elapsed_time = time.time() - start_time
        
        if response.status_code == 200:
            result = response.json()
            content = result['choices'][0]['message']['content']
            usage = result.get('usage', {})
            
            print(f"[OK] 状态码: {response.status_code}")
            print(f"[OK] 响应时间: {elapsed_time:.2f}秒")
            print(f"[OK] Token使用: 输入={usage.get('prompt_tokens', 0)}, "
                  f"输出={usage.get('completion_tokens', 0)}, "
                  f"总计={usage.get('total_tokens', 0)}")
            print(f"\n[<<] AI回复:\n{content}")
            return True
        else:
            print(f"[FAIL] 请求失败: {response.status_code}")
            print(f"   响应: {response.text}")
            return False
    except Exception as e:
        print(f"[FAIL] 请求异常: {e}")
        return False


def test_openai_sdk_chat():
    """测试OpenAI SDK方式调用"""
    print("\n" + "="*60)
    print("[TEST 4] OpenAI SDK调用")
    print("="*60)
    
    try:
        client = OpenAI(
            api_key=Config.API_KEY,
            base_url=Config.BASE_URL
        )
        
        print("[>>] 发送请求...")
        start_time = time.time()
        
        response = client.chat.completions.create(
            model=Config.MODEL,
            messages=[
                {"role": "system", "content": "你是一个有帮助的AI助手。"},
                {"role": "user", "content": "什么是负载均衡？请用一句话解释。"}
            ],
            temperature=0.7,
            max_tokens=100
        )
        
        elapsed_time = time.time() - start_time
        
        print(f"[OK] 响应时间: {elapsed_time:.2f}秒")
        print(f"[OK] Token使用: 输入={response.usage.prompt_tokens}, "
              f"输出={response.usage.completion_tokens}, "
              f"总计={response.usage.total_tokens}")
        print(f"\n[<<] AI回复:\n{response.choices[0].message.content}")
        return True
    except Exception as e:
        print(f"[FAIL] 请求异常: {e}")
        return False


def test_stream_chat():
    """测试流式输出"""
    print("\n" + "="*60)
    print("[TEST 5] 流式输出")
    print("="*60)
    
    try:
        client = OpenAI(
            api_key=Config.API_KEY,
            base_url=Config.BASE_URL
        )
        
        print("[>>] 发送流式请求...")
        print("[<<] AI回复（流式）:\n", end="")
        
        start_time = time.time()
        token_count = 0
        
        stream = client.chat.completions.create(
            model=Config.MODEL,
            messages=[
                {"role": "user", "content": "用三句话介绍一下人工智能的发展历程。"}
            ],
            temperature=0.8,
            max_tokens=200,
            stream=True
        )
        
        for chunk in stream:
            if chunk.choices[0].delta.content:
                content = chunk.choices[0].delta.content
                print(content, end="", flush=True)
                token_count += 1
        
        elapsed_time = time.time() - start_time
        
        print(f"\n\n[OK] 响应时间: {elapsed_time:.2f}秒")
        print(f"[OK] 接收到 {token_count} 个chunk")
        return True
    except Exception as e:
        print(f"\n[FAIL] 流式请求异常: {e}")
        return False


def test_multi_turn_chat():
    """测试多轮对话"""
    print("\n" + "="*60)
    print("[TEST 6] 多轮对话")
    print("="*60)
    
    try:
        client = OpenAI(
            api_key=Config.API_KEY,
            base_url=Config.BASE_URL
        )
        
        # 初始化对话历史
        conversation = [
            {"role": "system", "content": "你是一个有帮助的AI助手。"}
        ]
        
        # 第一轮
        user_msg1 = "我想了解机器学习，请简单介绍。"
        print(f"\n[USER] {user_msg1}")
        conversation.append({"role": "user", "content": user_msg1})
        
        response1 = client.chat.completions.create(
            model=Config.MODEL,
            messages=conversation,
            max_tokens=150
        )
        
        assistant_msg1 = response1.choices[0].message.content
        conversation.append({"role": "assistant", "content": assistant_msg1})
        print(f"[AI] {assistant_msg1}")
        
        # 第二轮
        user_msg2 = "它和深度学习有什么区别？"
        print(f"\n[USER] {user_msg2}")
        conversation.append({"role": "user", "content": user_msg2})
        
        response2 = client.chat.completions.create(
            model=Config.MODEL,
            messages=conversation,
            max_tokens=150
        )
        
        assistant_msg2 = response2.choices[0].message.content
        conversation.append({"role": "assistant", "content": assistant_msg2})
        print(f"[AI] {assistant_msg2}")
        
        print(f"\n[OK] 完成 2 轮对话")
        print(f"[OK] 对话历史长度: {len(conversation)} 条消息")
        return True
    except Exception as e:
        print(f"[FAIL] 多轮对话异常: {e}")
        return False


async def test_concurrent_requests():
    """测试并发请求"""
    print("\n" + "="*60)
    print("[TEST 7] 并发请求 (5个并发)")
    print("="*60)
    
    try:
        client = AsyncOpenAI(
            api_key=Config.API_KEY,
            base_url=Config.BASE_URL
        )
        
        questions = [
            "什么是人工智能？一句话回答。",
            "什么是机器学习？一句话回答。",
            "什么是深度学习？一句话回答。",
            "什么是神经网络？一句话回答。",
            "什么是大语言模型？一句话回答。"
        ]
        
        print("[>>] 同时发送5个请求...")
        start_time = time.time()
        
        tasks = []
        for q in questions:
            task = client.chat.completions.create(
                model=Config.MODEL,
                messages=[{"role": "user", "content": q}],
                max_tokens=50
            )
            tasks.append(task)
        
        results = await asyncio.gather(*tasks)
        
        elapsed_time = time.time() - start_time
        
        print(f"[OK] 总响应时间: {elapsed_time:.2f}秒")
        print(f"[OK] 平均每个请求: {elapsed_time/len(questions):.2f}秒")
        
        for i, (q, result) in enumerate(zip(questions, results), 1):
            print(f"\n[REQUEST {i}]")
            print(f"[Q] {q}")
            print(f"[A] {result.choices[0].message.content}")
        
        return True
    except Exception as e:
        print(f"[FAIL] 并发请求异常: {e}")
        return False


def test_custom_parameters():
    """测试自定义参数"""
    print("\n" + "="*60)
    print("[TEST 8] 自定义参数")
    print("="*60)
    
    try:
        client = OpenAI(
            api_key=Config.API_KEY,
            base_url=Config.BASE_URL
        )
        
        # 测试不同温度参数
        temperatures = [0.1, 0.7, 1.5]
        prompt = "用一句话描述春天。"
        
        print(f"[PROMPT] {prompt}\n")
        
        for temp in temperatures:
            print(f"[TEMP={temp}]")
            response = client.chat.completions.create(
                model=Config.MODEL,
                messages=[{"role": "user", "content": prompt}],
                temperature=temp,
                max_tokens=50
            )
            print(f"[REPLY] {response.choices[0].message.content}\n")
        
        print("[OK] 自定义参数测试完成")
        return True
    except Exception as e:
        print(f"[FAIL] 自定义参数测试异常: {e}")
        return False


# ==================== 主函数 ====================
def main():
    """主测试函数"""
    print("\n" + "="*60)
    print("vLLM 负载均衡服务 - 对话请求测试")
    print("="*60)
    
    print(f"\n[INFO] 服务地址: {Config.BASE_URL}")
    print(f"[INFO] API Key: {Config.API_KEY[:20]}...")
    print(f"[INFO] 模型名称: {Config.MODEL}")
    
    # 统计结果
    results = {}
    
    # 执行测试
    results['健康检查'] = test_health_check()
    results['模型列表'] = test_list_models()
    results['基础聊天'] = test_basic_chat()
    results['OpenAI SDK'] = test_openai_sdk_chat()
    results['流式输出'] = test_stream_chat()
    results['多轮对话'] = test_multi_turn_chat()
    
    # 并发测试（异步）
    print("\n准备进行并发测试...")
    results['并发请求'] = asyncio.run(test_concurrent_requests())
    
    results['自定义参数'] = test_custom_parameters()
    
    # 显示测试总结
    print("\n" + "="*60)
    print("[SUMMARY] 测试总结")
    print("="*60)
    
    passed = sum(results.values())
    total = len(results)
    
    for test_name, result in results.items():
        status = "[PASS]" if result else "[FAIL]"
        print(f"{status} {test_name}")
    
    print(f"\n[RESULT] 总计: {passed}/{total} 个测试通过")
    
    if passed == total:
        print("[SUCCESS] 所有测试通过！服务运行正常。")
    else:
        print("[WARNING] 部分测试失败，请检查服务配置。")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n[STOP] 测试被用户中断")
    except Exception as e:
        print(f"\n\n[ERROR] 程序异常: {e}")
        import traceback
        traceback.print_exc()
