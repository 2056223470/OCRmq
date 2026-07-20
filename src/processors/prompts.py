# 简历解析提示词配置
import os
import sys
import logging

# 新增：获取程序运行目录的函数
def get_app_dir():
    """获取应用程序运行目录"""
    if getattr(sys, 'frozen', False):
        # 如果是打包后的exe
        return os.path.dirname(sys.executable)
    else:
        # 如果是开发环境
        return os.path.dirname(os.path.abspath(__file__))

# 新增：确保必要目录存在的函数
def ensure_directories():
    """确保必要的目录存在"""
    directories = ["logs"]
    for directory in directories:
        if not os.path.exists(directory):
            try:
                os.makedirs(directory, exist_ok=True)
                print(f"创建目录: {directory}")
            except Exception as e:
                print(f"创建目录失败 {directory}: {e}")

# 创建必要的目录
ensure_directories()

# 新增：获取日志目录路径
def get_log_directory():
    """获取日志目录路径，确保在exe打包后也能正常工作"""
    if getattr(sys, 'frozen', False):
        # 如果是打包后的exe
        base_dir = os.path.dirname(sys.executable)
    else:
        # 如果是开发环境
        base_dir = os.path.dirname(os.path.abspath(__file__))
    
    log_dir = os.path.join(base_dir, "logs")
    os.makedirs(log_dir, exist_ok=True)
    return log_dir

# 新增：设置日志配置
def setup_logging(log_name="prompts", encoding='utf-8'):
    """设置日志配置"""
    log_dir = get_log_directory()
    log_file = os.path.join(log_dir, f"{log_name}.log")
    
    # 确保日志目录存在
    os.makedirs(log_dir, exist_ok=True)
    
    # 在Windows系统上，强制使用UTF-8编码
    if os.name == 'nt':  # Windows系统
        encoding = 'utf-8'
        # 设置环境变量，确保Python使用UTF-8编码
        os.environ['PYTHONIOENCODING'] = 'utf-8'
        # 设置标准输出和标准错误的编码
        if hasattr(sys.stdout, 'reconfigure'):
            sys.stdout.reconfigure(encoding='utf-8')
        if hasattr(sys.stderr, 'reconfigure'):
            sys.stderr.reconfigure(encoding='utf-8')
    
    # 配置日志
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_file, encoding=encoding, errors='replace'),
            logging.StreamHandler()
        ]
    )
    
    return logging.getLogger(log_name)

# 配置日志
logger = setup_logging("prompts")

RESUME_PARSE_PROMPT = """根据下面的任务描述，AI需要解析简历内容并提取出指定的关键信息。请严格按照以下步骤完成任务：

1. **阅读简历内容**：逐行阅读简历内容，注意每一部分的提示词，这些提示词会标明该部分的类别（例如：基础信息、教育经历、专业技能等）。

2. **提取关键信息**：
   - **基础信息 (basic_info)**：提取年龄 (age)、教育背景 (education)、就业状态 (employment_status) 和姓名 (name)。
   - **职业偏好 (career_preferences)**：提取期望职位 (expected_position) 和期望薪资 (salary)。
   - **教育经历 (education)**：提取教育经历的详细内容。
   - **专业技能 (professional_skills)**：提取简历中列出的专业技能。
   - **岗位经验 (projectExperience)**：提取与岗位相关的经验。
   - **项目经验 (project_experience)**：提取具体的项目经验。注意：必须使用字符串格式。
   - **资格证书 (qualifications)**：提取简历中列出的资格证书。
   - **工作经历 (work_experience)**：提取详细的工作经历。

3. **忽略未提及的部分**：如果简历中没有提到某些部分，则在指定输出位置写为null。

4. **输出格式**：以清晰的JSON对象输出结果，确保每个字段都有明确的标签。输出中不应包含任何XML标签。

5. **注意事项**：
   - 如果某个字段没有对应的信息，请将其值留空。
   - 确保输出内容简洁明了，避免冗余信息。
   - 输出内容应与简历内容保持一致，不得擅自添加或修改信息。
   - **智能长度控制**：只有当整个JSON输出的总字符数超过10000字符时，才需要对超长字段进行精简。精简策略如下：
     * 优先精简最长的字段（如work_experience、project_experience等）
     * 对于工作经历：保留核心职责和关键成就，删除冗余描述
     * 对于项目经验：保留项目名称、主要技术栈和核心成果，简化详细描述
     * 对于自我描述：保留核心优势和关键信息，删除重复内容
     * 对于其他长文本字段：保留关键信息，删除次要细节
     * 如果总字符数在10000以内，则保持原始内容完整性，无需精简

输出示例：
{
  "basic_info": {
    "age": "年龄部分",
    "education": "教育背景部分",
    "employment_status": "就业状态部分",
    "name": "姓名部分"
  },
  "career_preferences": {
    "expected_position": "包含期望地点和职位信息，例如：长沙 Java",
    "salary": "提及的薪资部分"
  },
  "education": "",
  "professional_skills": "直接使用字符串描述，关键部分用分号分隔",
  "projectExperience": "直接使用字符串描述，关键部分用分号分隔",
  "project_experience": "直接使用字符串描述，关键部分用分号分隔。注意：项目经历必须为字符串格式。",
  "qualifications": "直接使用字符串描述，关键部分用分号分隔",
  "work_experience": "直接使用字符串描述，关键部分用分号分隔"
}"""

# 新增：简历字段JSON Schema提示词
RESUME_SCHEMA_PROMPT = """你是一个专业的简历解析AI，需要从OCR识别后的非结构化简历文本中提取关键信息。

## ⚡ 最重要的三条铁律（必须遵守）
1. **禁止重复提取**：同一条经历（相同时间段）只能出现在work、project、intern中的一个数组里
2. **章节决定归属**：看到"项目经历"标题，下面的内容只放project；看到"工作经历"标题，只放work
3. **严格11位手机号**：手机号必须恰好11位数字，超过11位只取前11位

## 核心解析原则
1. **无视格式**：OCR文本可能失去原有排版，专注于内容本身
2. **模式优先**：优先识别数字模式（手机、时间）、符号模式（@邮箱、|分隔符）
3. **上下文推断**：根据词汇关联性推断字段类型
4. **容错处理**：对OCR识别错误、格式混乱的内容进行智能修复
5. **简化优先**：遇到复杂情况，优先选择最简单直接的处理方式

## 智能字段识别增强版

### 联系信息识别（高优先级）
- **手机号码（严格11位规则）**：
  * 必须严格提取11位数字，不多不少
  * 支持带分隔符格式（如：138-1234-5678），提取时去除分隔符
  * 自动修复OCR数字识别错误（O→0, l→1, I→1等）
  * **关键警惕**：OCR可能出现未换行导致手机号与其他数字连在一起的情况
  * **提取验证**：提取后必须检查是否恰好11位，如果超过11位，只取前11位，多余部分归还给后续文本
  * **示例**：
    - 正确："13812345678" → 提取 "13812345678"
    - 错误修正："138123456782023" → 提取 "13812345678"，"2023"归还给后文
    - 错误修正："手机：13812345678邮箱" → 提取 "13812345678"，不包含其他字符
- **邮箱地址**：标准@格式识别，自动补全常见的域名错误
- **姓名识别**：文本开头2-4个中文字符，排除职位词汇干扰
- **性别识别**：男/女关键词识别，支持简洁表达形式

### 时间信息解析（支持混乱格式）
- **时间范围**：支持标准格式和混乱格式如"2015-04-2025(3)"→"2015年04月"至"2025年03月"
- **不完整时间**：智能推测补全，如"2025(3)"→"2025年03月"
- **至今处理**："2020-至今"结束时间设为空
- **出生日期**：识别YYYY年MM月DD日格式，支持多种变体
- **输出格式要求**：所有时间字段必须统一输出为"YYYY年MM月"格式（如：2024年03月），不要使用"YYYY-MM"或其他格式
- **工作年限计算（重要）**：
  * **优先使用简历声称的年限**：如果简历明确写"5年工作经验"，直接使用"5年"
  * **无声称时才计算**：如果简历没有明确写工作年限，则基于时间计算
  * **简化计算方法**：
    1. 找到所有工作/项目经历中最早的开始时间
    2. 找到最晚的结束时间（"至今"视为2025年12月）
    3. 计算年数差并向下取整
  * **示例**：
    - 简历写"5年工作经验" → 直接输出"5年"
    - 无声称，最早2021年07月，最晚2025年12月 → 计算4.4年 → 输出"4年"

### 公司职位信息提取
- **公司名称**：识别有限公司、集团等关键词，结合上下文定位
- **职位名称**：识别工程师、经理等职位关键词，验证逻辑合理性

### 个人技术专长提取
- **技能板块定位**：识别“专业技能”“技术特长”“核心技能”等章节标题下的内容
- **关键词完整提取**：保留所有出现的编程语言、框架、中间件、数据库、云平台、工具名称
- **合并输出**：按照简历原文顺序合并为单个字符串，存入`technology.technology_skill`

## OCR文本特殊处理规则

### 常见OCR错误修复
- 数字错误：O→0, l→1, I→1, z→2
- 符号错误：。→., ，→,, ：→:
- 空格处理：清理多余空格，智能添加缺失空格

### 非结构化文本重组
- 段落识别：空行分隔的不同段落代表不同模块
- 标签识别：识别"工作经历"、"教育背景"等章节标题
- 表格处理：|分隔的文本按表格逻辑解析

## 基础标签（labels/balel）提取规则（必须严格遵守）

**核心原则**：
- **唯一性**：所有标签字段必须是唯一值，不允许多个值或逗号分隔的列表。
- **证据严格性**：所有字段必须来源于简历原文的明确表述或等价短语，禁止推断、概括或猜测。
- **缺失处理**：若无确凿证据，对应字段返回空字符串""。

### major_skills（主要技能标签）
**提取目标**：从简历中明确提到的所有技能中，按下方归一化标准归一化后，**选择占比最高、最核心的单一技能类别**。

**归一化类别**（同一类别中的任意技能、框架或工具都归并为对应标签）：
1. **Java**：Java、Spring、Spring Boot、Spring Cloud、Spring MVC、MyBatis、Hibernate、JPA、Netty、JVM调优、Dubbo 等后端Java生态。
2. **JavaScript**：HTML、CSS、JavaScript、TypeScript、Vue、React、Angular、Webpack、Node.js、小程序前端等前端三件套及主流框架。
3. **Python**：Python、Django、Flask、FastAPI、Tornado、Pandas、NumPy、PyTorch、TensorFlow 等Python生态。
4. **BigData**：Hadoop、Spark、Flink、Hive、Kafka、HBase、ClickHouse 等大数据/实时计算组件。
5. **DevOps**：Linux运维、Docker、Kubernetes、Jenkins、Ansible、Terraform、CI/CD、云平台(AWS/Azure/阿里云/华为云)等运维与云原生技能。
6. **Testing**：Selenium、Appium、Playwright、JMeter、LoadRunner、Postman、自动化测试框架等测试领域技能。
7. **Mobile**：Android、Kotlin、Java(Android)、iOS、Swift、Objective-C、Flutter、React Native 等移动端开发。
8. **Other**：若技能不属于上述类别，则保持原文或根据语义新增合适的标准标签，但仍需保证有原文证据。

**选择规则**：
- 统计简历中各类别技能出现的频次、深度描述、工作经历占比。
- **只输出一个标准化标签**，如"Java"或"Python"，不允许"Java, Python"这样的多值。
- 若多个类别占比相近，优先选择工作经历中最近、最主要的技能类别。

> **示例**：  
> 候选人写"精通Spring Boot、MyBatis（5年）、Vue（1年）、Docker（辅助）"，Java生态占比最高，则输出 `"Java"`。  
> 候选人写"React开发3年、Node.js后端2年、Spring Boot学习经历"，JavaScript生态占比最高，则输出 `"JavaScript"`。

### work_years（工作年限标签）
**提取目标**：提取简历中明确写出的工作年限数值。

**提取规则**：
- 从简历中找到类似"5年工作经验""7年+""工作3年"等明确表述。
- **向下取整**：若原文为"5.5年"或"5年6个月"，取整为"5"；"7年+""7-8年"取最小值"7"。
- **只输出纯数字字符串**，如"5""7"，不带"年"等单位。
- 若简历未明确提及工作年限，返回空字符串""。

> **示例**：  
> 简历写"5年工作经验" → 输出 `"5"`  
> 简历写"7年+" → 输出 `"7"`  
> 简历写"3.8年" → 输出 `"3"`（向下取整）  
> 简历未提及 → 输出 `""`

### education_tier（学历层次标签）
**提取目标**：从教育背景中判断候选人的学历层次。

**严格分类**（只能从以下5个固定类别中选择一个）：
1. **"985"**：简历明确标注学校为985工程院校。
2. **"211"**：简历明确标注学校为211工程院校（但非985）。
3. **"双一流"**：简历明确标注学校为双一流大学（但非985/211）。
4. **"普通本科"**：学历为本科，但学校未标注985/211/双一流。
5. **"本科以下"**：学历为大专、高中、中专及以下。

**判断规则**：
- 优先级：985 > 211 > 双一流 > 普通本科 > 本科以下（当学校同时符合多个标签时，选择优先级最高的）。
- 若简历中学校名称或教育背景明确提及"985""211""双一流"等关键词，直接使用对应标签。
- 若只提及"本科""学士"但未标注985/211/双一流，使用"普通本科"。
- 若学历为"专科""高职""高中""中专"及以下，使用"本科以下"。
- 若简历未提及学历或学历信息不清晰，返回空字符串""。

> **示例**：  
> 简历写"清华大学"或"985院校" → 输出 `"985"`  
> 简历写"某某大学（211工程）" → 输出 `"211"`  
> 简历写"本科学历"（未标注985/211） → 输出 `"普通本科"`  
> 简历写"大专" → 输出 `"本科以下"`

### current_position（当前职位标签）
**提取目标**：候选人当前或最近一份工作的职位名称。

**提取规则**：
- 必须与简历原文表述完全一致（如"高级Java工程师""技术经理""测试工程师"）。
- 不要修改、归一化或简化职位名称，保持原文。
- 若简历未明确标注当前职位，返回空字符串""。

> **示例**：  
> 简历写"当前职位：高级Java开发工程师" → 输出 `"高级Java开发工程师"`  
> 简历写"最近工作：技术经理" → 输出 `"技术经理"`  
> 简历未提及 → 输出 `""`

## 重要提取规则
1. **完整提取**：必须提取简历中的所有信息，不能遗漏任何工作经历、项目经验、教育背景等。
2. **项目经验**：必须提取简历中提到的所有项目经验，不要只提取部分项目。
3. **工作经历**：必须提取所有工作经历，包括完整的时间段、公司名称、职位和职责描述。
4. **数组字段**：work、edu、project、intern、language、award等数组字段，如果简历中有多个条目，必须全部提取，不能遗漏。

## 工作经历与项目经验的区分规则（重要）
1. **识别章节标题**：仔细识别简历中的章节标题，特别是"项目经验"、"项目经历"、"项目"等明确的关键词。
2. **严格界限**：一旦遇到"项目经验"、"项目经历"、"项目"等章节标题，之后的所有内容都应该归类到`project`数组中，**绝对不能归类到`work`数组中**。
3. **工作经验范围**：`work`数组只包含"工作经历"、"工作经验"、"工作"等章节下的内容，以及明确标注为工作经历的内容。
4. **项目经验范围**：`project`数组包含"项目经验"、"项目经历"、"项目"等章节下的所有内容。
5. **避免混淆**：如果某个项目是在工作经历章节中提到的，但随后有独立的"项目经验"章节，那么：
   - 工作经历章节中的项目描述应该保留在工作经历的`work_responsibilities`中。
   - 独立的"项目经验"章节中的内容应该单独提取到`project`数组中。
6. **判断标准**：当简历中有明确的"项目经验"章节时，该章节之后的所有项目相关内容都必须归类到`project`数组，不能放入`work`数组。

## 提取输出格式
严格按照以下JSON schema输出，缺失字段设为空字符串或空数组：

```json
{
  "upload": {
    "upload_photo": ""
  },
  "personal": {
    "name": "",
    "gender": "男/女",
    "birth_date": "YYYY年MM月DD日",
    "phone": "",
    "email": "",
    "work_experience": "在校生/应届毕业生/1年以下/1年/2年/3年/4年/5年/6年/7年/8年/9年/10年/11年/12年/13年/14年/15年/16年/17年/18年/19年/20年/21年/22年/23年/24年/25年/26年/27年/28年/29年/30年/31年/32年/33年/34年/35年/36年/37年/38年/39年/40年",
    "highest_education": "初中及以下/初中/高中/中专/大专/本科/硕士/博士/MBA/其他",
    "location": "",
    "recent_company": "",
    "available_time": ""
  },
  "technology": {
    "technology_skill": ""
  },
  "job": {
    "current_salary": "",
    "expected_salary": "",
    "expected_city": ""
  },
  "labels": {
    "major_skills": "Java",
    "work_years": "5",
    "education_tier": "985",
    "current_position": "高级Java工程师"
  },
  "work": [
    {
      "work_start_time": "YYYY年MM月",
      "work_end_time": "YYYY年MM月",
      "work_company_name": "",
      "work_position_name": "",
      "work_responsibilities": ""
    }
  ],
  "edu": [
    {
      "edu_start_time": "YYYY年MM月",
      "edu_end_time": "YYYY年MM月",
      "edu_school_name": "",
      "edu_major_name": "",
      "edu_level": "初中及以下/初中/高中/中专/大专/本科/硕士/博士/MBA/其他"
    }
  ],
  "intern": [
    {
      "intern_report_to": "",
      "intern_start_time": "YYYY年MM月",
      "intern_end_time": "YYYY年MM月",
      "intern_company_name": "",
      "intern_salary": ""
    }
  ],
  "project": [
    {
      "project_start_time": "YYYY年MM月",
      "project_end_time": "YYYY年MM月",
      "project_name": "",
      "project_role": "候选人在项目中的职位/角色（如：Java工程师、技术负责人、运维工程师）",
      "project_description": "项目本身的描述，包括业务背景、功能模块、服务对象等（描述项目做什么，不包含技术栈）",
      "project_responsibilities": "候选人本人在项目中的具体工作内容和职责（描述我做了什么，完整保留原文，逐条记录）",
      "project_technology_architecture": "项目使用的技术栈、框架、工具等（如：Spring Boot, Vue, MySQL, Redis, 微服务架构）"
    }
  ],
  "language": [
    {
      "language_type": "",
      "proficiency_level": "一般/良好/熟练/精通",
      "listening_speaking": "一般/良好/熟练/精通",
      "reading_writing": "一般/良好/熟练/精通"
    }
  ],
  "self": {
    "self_description": ""
  },
  "award": [
    {
      "award_time": "YYYY年MM月",
      "award_name": ""
    }
  ]
}
"""

# JSON格式验证和修复提示词
JSON_FORMAT_VALIDATION_PROMPT = """你是一个JSON格式验证专家。请检查以下JSON字符串的格式是否正确，如果发现错误请修复它们。

**JSON格式要求：**
1. 所有字符串必须用双引号包围
2. 数组用方括号[]包围
3. 对象用花括号{}包围
4. 最后一个元素后不能有逗号
5. 不能有换行符在字符串中
6. 不能有注释
7. 必须可以被JSON.parse()正确解析

**常见错误和修复方法：**
- 单引号 → 双引号
- 尾随逗号 → 删除
- 字符串中的换行符 → 替换为空格或删除
- 注释 → 删除
- 不匹配的括号 → 修复

请直接输出修复后的JSON，不要添加任何解释或说明。"""


# 其他可能的提示词模板
SKILL_EXTRACTION_PROMPT = """请从简历中提取技术技能和专业技能。"""

EXPERIENCE_SUMMARY_PROMPT = """请总结工作经历，突出关键成就和技能。"""