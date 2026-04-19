using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using Elastic.Clients.Elasticsearch.Mapping;
using Elastic.Clients.Elasticsearch.QueryDsl;
using Elastic.Clients.Elasticsearch.Aggregations;
using System;
using System.Threading.Tasks;
using System.Collections.Generic;
using Elastic.Clients.Elasticsearch.Core.Bulk;
using System.Linq;
using Elastic.Clients.Elasticsearch.Core.Search;

Console.WriteLine("========================================");
Console.WriteLine("  Elasticsearch 电商同义词搜索演示");
Console.WriteLine("  使用 synonym_graph 搜索时扩展");
Console.WriteLine("========================================\n");

// 配置客户端
var settings = new ElasticsearchClientSettings(new Uri("http://elastic:elastic@localhost:9200"))
    .DefaultIndex("ecommerce_products")
    .DisableDirectStreaming(true)
    .PrettyJson(true);

var client = new ElasticsearchClient(settings);

// 检查ES连接
try
{
    var ping = await client.PingAsync();
    if (!ping.IsValidResponse)
    {
        Console.WriteLine("❌ 无法连接到 Elasticsearch，请检查: docker run -d -p 9200:9200 -e \"discovery.type=single-node\" -e \"xpack.security.enabled=false\" elasticsearch:8.11.0");
        return;
    }
    Console.WriteLine("✅ 已连接到 Elasticsearch\n");
}
catch (Exception ex)
{
    Console.WriteLine($"❌ 连接失败: {ex.Message}");
    return;
}

// 1. 创建索引（关键：synonym_graph仅在搜索分析器中使用）
await CreateIndexWithSynonymGraphAsync(client);

// 2. 导入测试数据
await SeedProductsAsync(client);

// 等待索引刷新
await Task.Delay(1500);
Console.WriteLine();

// 3. 运行各种搜索测试
await RunAllTestsAsync(client);

Console.WriteLine("\n========================================");
Console.WriteLine("  所有测试完成！");
Console.WriteLine("========================================");

#region 索引创建（核心配置）

static async Task CreateIndexWithSynonymGraphAsync(ElasticsearchClient client)
{
    const string indexName = "ecommerce_products";
    
    Console.WriteLine($"正在创建索引: {indexName}");
    Console.WriteLine("配置说明：");
    Console.WriteLine("  - 索引分析器: ik_max_word (标准分词，不同义词)");
    Console.WriteLine("  - 搜索分析器: ik_smart + synonym_graph (搜索时同义词扩展)");
    Console.WriteLine();

    // 先删除旧索引
    try
    {
        await client.Indices.DeleteAsync(indexName);
        Console.WriteLine($"  已删除旧索引: {indexName}");
    }
    catch { }

    // 同义词列表（内联定义，也可使用synonyms_path从文件加载）
    var synonymRules = new[]
    {
        // 电子产品同义词
        "手机,移动电话,智能手机,cellphone,mobile",
        "电脑,计算机,PC,笔记本,笔记本电脑,laptop",
        "电视机,电视,彩电,TV,television",
        "冰箱,电冰箱,冷藏柜,冰柜,refrigerator,fridge",
        "空调,冷气,空调机,air conditioner,AC",
        "洗衣机,滚筒洗衣机,波轮洗衣机,washing machine,washer",
        "平板,平板电脑,pad,tablet",
        
        // 品牌同义词
        "华为,huawei,HONOR,荣耀",
        "苹果,Apple,iPhone,MacBook,iPad,Mac",
        "小米,xiaomi,红米,redmi",
        
        // 尺寸同义词
        "大屏,大屏幕,大尺寸,big screen",
        "小屏,小屏幕,小尺寸,compact",
        
        // 特性同义词
        "高清,超清,2K,4K,8K,HD,UHD",
        "快充,快速充电,闪充,超级快充,fast charge"
    };

    var createResponse = await client.Indices.CreateAsync(indexName, c => c
        .Settings(s => s
            .NumberOfShards(1)
            .NumberOfReplicas(0)
            //.RefreshInterval(-1) // 批量导入时禁用刷新，提升性能
            .Analysis(a => a
                // ========== 核心：synonym_graph 过滤器 ==========
                .TokenFilters(tf => tf
                    .SynonymGraph("search_synonym_graph", sg => sg
                        .Synonyms(synonymRules)
                        .Expand(true)      // 双向扩展（A=>B, B=>A）
                        .Lenient(true)     // 容错处理
                    )
                )
                // ========== 分析器配置 ==========
                .Analyzers(an => an
                    // 索引时分析器：标准分词，不扩展同义词
                    .Custom("index_analyzer", ca => ca
                        .Tokenizer("ik_max_word")
                        .Filter(new[] { "lowercase", "asciifolding" })
                    )
                    // 搜索时分析器：使用 synonym_graph 扩展同义词
                    .Custom("search_synonym_analyzer", ca => ca
                        .Tokenizer("ik_smart")
                        .Filter(new[] { "lowercase", "asciifolding", "search_synonym_graph" })
                    )
                )
            )
        )
        .Mappings(m => m
            .Properties<Product>(p => p
                // 商品ID
                .Keyword(k => k.SkuId)
                
                // 标题：索引用ik_max_word，搜索用同义词分析器
                .Text(t => t.Title, t => t
                    .Analyzer("index_analyzer")
                    .SearchAnalyzer("search_synonym_analyzer")
                    //.Boost(5.0)  // 标题权重最高
                )
                
                // 副标题/卖点
                .Text(t => t.SubTitle, t => t
                    .Analyzer("index_analyzer")
                    .SearchAnalyzer("search_synonym_analyzer")
                    //.Boost(2.0)
                )
                
                // 描述
                .Text(t => t.Description, t => t
                    .Analyzer("index_analyzer")
                    .SearchAnalyzer("search_synonym_analyzer")
                    //.Boost(1.0)
                )
                
                // 品牌（keyword用于精确匹配和聚合）
                .Keyword(k => k.Brand)
                .Keyword(k => k.BrandKeyword)  // 用于同义词搜索的品牌字段
                
                // 分类
                .Keyword(k => k.Category)
                .Keyword(k => k.SubCategory)
                
                // 价格
                .IntegerNumber(i => i.Price)
                .IntegerNumber(i => i.OriginalPrice)
                
                // 库存
                .IntegerNumber(i => i.Stock)
                .Boolean(b => b.InStock)
                
                // 销量和评分
                .IntegerNumber(i => i.SalesCount)
                .DoubleNumber(d => d.Rating)
                .IntegerNumber(i => i.ReviewCount)

                // 属性（嵌套对象）
                .Nested("attributes", new NestedProperty
                {
                    Properties = new Properties(new Dictionary<PropertyName, IProperty>
                    {
                        {
                            nameof(ProductAttribute.Name),
                            new KeywordProperty()
                        },
                            {
                            nameof(ProductAttribute.Value),
                            new KeywordProperty()
                        }
                    })
                })
                // 标签
                .Keyword(k => k.Tags)
                
                // 时间
                .Date(d => d.CreatedAt)
                .Date(d => d.UpdatedAt)
            )
        )
    );

    if (createResponse.IsValidResponse)
    {
        Console.WriteLine("✅ 索引创建成功！");
        Console.WriteLine($"   - synonym_graph 规则数: {synonymRules.Length}");
    }
    else
    {
        Console.WriteLine($"❌ 索引创建失败: {createResponse.DebugInformation}");
    }
}

#endregion

#region 测试数据

static async Task SeedProductsAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n导入测试数据...");
    
    var products = new List<Product>
    {
        // ========== 手机类 ==========
        new()
        {
            SkuId = "PHONE-001",
            Title = "华为 Mate 60 Pro 智能手机 5G全网通",
            SubTitle = "鸿蒙系统 卫星通话 徕卡影像 快充",
            Description = "华为最新旗舰手机，支持5G网络，徕卡影像系统，大电池超级快充，商务首选移动电话",
            Brand = "华为",
            BrandKeyword = "华为 huawei HONOR 荣耀",
            Category = "手机",
            SubCategory = "智能手机",
            Price = 6999,
            OriginalPrice = 7999,
            Stock = 100,
            InStock = true,
            SalesCount = 15000,
            Rating = 4.8,
            ReviewCount = 5200,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "6.82英寸" },
                new ProductAttribute { Name = "电池容量", Value = "5000mAh" },
                new ProductAttribute { Name = "存储", Value = "512GB" },
                new ProductAttribute { Name = "颜色", Value = "雅丹黑" }
            },
            Tags = new[] { "热销", "旗舰", "新品" },
            CreatedAt = DateTime.Now.AddMonths(-2),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PHONE-002",
            Title = "Apple iPhone 15 Pro Max 移动电话",
            SubTitle = "钛金属设计 高清大屏 A17 Pro芯片",
            Description = "苹果最新手机，钛金属机身，专业级摄像系统，大屏显示效果出色",
            Brand = "苹果",
            BrandKeyword = "苹果 Apple iPhone MacBook",
            Category = "手机",
            SubCategory = "智能手机",
            Price = 9999,
            OriginalPrice = 10999,
            Stock = 80,
            InStock = true,
            SalesCount = 28000,
            Rating = 4.9,
            ReviewCount = 8900,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "6.7英寸" },
                new ProductAttribute { Name = "电池容量", Value = "4422mAh" },
                new ProductAttribute { Name = "存储", Value = "256GB" },
                new ProductAttribute { Name = "颜色", Value = "原色钛金属" }
            },
            Tags = new[] { "热销", "旗舰", "拍照强" },
            CreatedAt = DateTime.Now.AddMonths(-3),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PHONE-003",
            Title = "小米14 徕卡光学镜头智能手机",
            SubTitle = "骁龙8 Gen3 小屏旗舰 快充",
            Description = "小米数字旗舰，徕卡光学镜头加持，小屏手感好，支持快充",
            Brand = "小米",
            BrandKeyword = "小米 xiaomi redmi 红米",
            Category = "手机",
            SubCategory = "智能手机",
            Price = 3999,
            OriginalPrice = 4299,
            Stock = 200,
            InStock = true,
            SalesCount = 12000,
            Rating = 4.6,
            ReviewCount = 3400,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "6.36英寸" },
                new ProductAttribute { Name = "电池容量", Value = "4610mAh" },
                new ProductAttribute { Name = "存储", Value = "256GB" },
                new ProductAttribute { Name = "颜色", Value = "黑色" }
            },
            Tags = new[] { "性价比", "拍照好" },
            CreatedAt = DateTime.Now.AddMonths(-4),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PHONE-004",
            Title = "红米 K70 Pro 性价比游戏手机",
            SubTitle = "2K高清屏 120W闪充 大电池",
            Description = "红米K系列旗舰，2K高清大屏幕，支持120W超级快充，游戏性能强",
            Brand = "小米",
            BrandKeyword = "小米 xiaomi redmi 红米",
            Category = "手机",
            SubCategory = "游戏手机",
            Price = 3299,
            OriginalPrice = 3599,
            Stock = 300,
            InStock = true,
            SalesCount = 8500,
            Rating = 4.5,
            ReviewCount = 2100,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "6.67英寸" },
                new ProductAttribute { Name = "电池容量", Value = "5000mAh" },
                new ProductAttribute { Name = "存储", Value = "256GB" },
                new ProductAttribute { Name = "刷新率", Value = "120Hz" }
            },
            Tags = new[] { "游戏", "快充", "高清屏" },
            CreatedAt = DateTime.Now.AddMonths(-1),
            UpdatedAt = DateTime.Now
        },
        
        // ========== 电脑类 ==========
        new()
        {
            SkuId = "PC-001",
            Title = "联想拯救者Y9000P 游戏笔记本",
            SubTitle = "RTX4060显卡 高性能电竞PC",
            Description = "专业游戏笔记本电脑，RTX4060显卡，高性能处理器，电竞首选计算机",
            Brand = "联想",
            BrandKeyword = "联想 lenovo ThinkPad",
            Category = "电脑",
            SubCategory = "游戏本",
            Price = 8999,
            OriginalPrice = 9999,
            Stock = 50,
            InStock = true,
            SalesCount = 6200,
            Rating = 4.7,
            ReviewCount = 1800,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "16英寸" },
                new ProductAttribute { Name = "显卡", Value = "RTX4060" },
                new ProductAttribute { Name = "内存", Value = "16GB" },
                new ProductAttribute { Name = "存储", Value = "1TB SSD" }
            },
            Tags = new[] { "游戏", "高性能" },
            CreatedAt = DateTime.Now.AddMonths(-5),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PC-002",
            Title = "MacBook Pro 14英寸 M3 Pro芯片笔记本电脑",
            SubTitle = "专业级PC 长续航 高清屏",
            Description = "Apple专业级笔记本，M3 Pro芯片性能强劲，高清显示，长续航，设计师首选计算机",
            Brand = "苹果",
            BrandKeyword = "苹果 Apple MacBook Mac",
            Category = "电脑",
            SubCategory = "轻薄本",
            Price = 14999,
            OriginalPrice = 16999,
            Stock = 30,
            InStock = true,
            SalesCount = 4500,
            Rating = 4.8,
            ReviewCount = 1200,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "14.2英寸" },
                new ProductAttribute { Name = "芯片", Value = "M3 Pro" },
                new ProductAttribute { Name = "内存", Value = "18GB" },
                new ProductAttribute { Name = "存储", Value = "512GB" }
            },
            Tags = new[] { "专业", "设计", "长续航" },
            CreatedAt = DateTime.Now.AddMonths(-2),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PC-003",
            Title = "华为MateBook X Pro 轻薄本电脑",
            SubTitle = "3K触控屏 商务办公PC 超轻薄",
            Description = "华为旗舰轻薄笔记本，3K高清触控屏幕，商务办公首选计算机，支持快充",
            Brand = "华为",
            BrandKeyword = "华为 huawei HONOR 荣耀",
            Category = "电脑",
            SubCategory = "轻薄本",
            Price = 7999,
            OriginalPrice = 8999,
            Stock = 60,
            InStock = true,
            SalesCount = 3800,
            Rating = 4.6,
            ReviewCount = 950,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "14.2英寸" },
                new ProductAttribute { Name = "处理器", Value = "i7-1360P" },
                new ProductAttribute { Name = "内存", Value = "16GB" },
                new ProductAttribute { Name = "重量", Value = "1.26kg" }
            },
            Tags = new[] { "轻薄", "触控屏", "商务" },
            CreatedAt = DateTime.Now.AddMonths(-6),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PC-004",
            Title = "戴尔XPS 13 超极本 PC电脑",
            SubTitle = "轻薄便携 商务计算机首选",
            Description = "戴尔XPS系列超极本，轻薄便携设计，高清窄边框屏幕，商务办公笔记本电脑",
            Brand = "戴尔",
            BrandKeyword = "戴尔 dell XPS",
            Category = "电脑",
            SubCategory = "轻薄本",
            Price = 8999,
            OriginalPrice = 9999,
            Stock = 40,
            InStock = true,
            SalesCount = 2800,
            Rating = 4.5,
            ReviewCount = 720,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "13.4英寸" },
                new ProductAttribute { Name = "处理器", Value = "i7-1360P" },
                new ProductAttribute { Name = "内存", Value = "16GB" },
                new ProductAttribute { Name = "重量", Value = "1.17kg" }
            },
            Tags = new[] { "轻薄", "商务" },
            CreatedAt = DateTime.Now.AddMonths(-8),
            UpdatedAt = DateTime.Now
        },
        
        // ========== 家电类 ==========
        new()
        {
            SkuId = "APPLIANCE-001",
            Title = "海尔双开门冰箱 大容量电冰箱",
            SubTitle = "风冷无霜 变频节能冷藏柜",
            Description = "海尔双开门大冰箱，风冷无霜技术，变频节能，大容量冷藏柜适合大家庭",
            Brand = "海尔",
            BrandKeyword = "海尔 haier",
            Category = "家电",
            SubCategory = "冰箱",
            Price = 3999,
            OriginalPrice = 4599,
            Stock = 80,
            InStock = true,
            SalesCount = 8900,
            Rating = 4.7,
            ReviewCount = 2300,
            Attributes = new[]
            {
                new ProductAttribute { Name = "容量", Value = "535L" },
                new ProductAttribute { Name = "能效", Value = "一级" },
                new ProductAttribute { Name = "类型", Value = "对开门" }
            },
            Tags = new[] { "大容量", "节能" },
            CreatedAt = DateTime.Now.AddMonths(-10),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "APPLIANCE-002",
            Title = "格力变频空调 冷暖空调机",
            SubTitle = "一级能效 智能冷气 省电",
            Description = "格力变频冷暖空调，一级能效省电，智能温控冷气，卧室客厅皆可用",
            Brand = "格力",
            BrandKeyword = "格力 gree",
            Category = "家电",
            SubCategory = "空调",
            Price = 2999,
            OriginalPrice = 3499,
            Stock = 120,
            InStock = true,
            SalesCount = 12000,
            Rating = 4.6,
            ReviewCount = 3500,
            Attributes = new[]
            {
                new ProductAttribute { Name = "匹数", Value = "1.5匹" },
                new ProductAttribute { Name = "能效", Value = "一级" },
                new ProductAttribute { Name = "类型", Value = "壁挂式" }
            },
            Tags = new[] { "热销", "省电" },
            CreatedAt = DateTime.Now.AddMonths(-12),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "APPLIANCE-003",
            Title = "小米电视65英寸 4K高清电视机",
            SubTitle = "智能电视 HDR彩电 大屏",
            Description = "小米智能电视65英寸4K高清大屏幕，HDR显示技术，智能语音彩电",
            Brand = "小米",
            BrandKeyword = "小米 xiaomi redmi",
            Category = "家电",
            SubCategory = "电视",
            Price = 2999,
            OriginalPrice = 3499,
            Stock = 150,
            InStock = true,
            SalesCount = 15000,
            Rating = 4.5,
            ReviewCount = 4200,
            Attributes = new[]
            {
                new ProductAttribute { Name = "尺寸", Value = "65英寸" },
                new ProductAttribute { Name = "分辨率", Value = "4K" },
                new ProductAttribute { Name = "智能", Value = "是" }
            },
            Tags = new[] { "热销", "大屏", "高清" },
            CreatedAt = DateTime.Now.AddMonths(-6),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "APPLIANCE-004",
            Title = "小天鹅滚筒洗衣机 washing machine",
            SubTitle = "10公斤大容量 全自动洗衣机",
            Description = "小天鹅滚筒洗衣机，10公斤大容量，全自动洗涤程序，省水省电washer",
            Brand = "小天鹅",
            BrandKeyword = "小天鹅 littleswan",
            Category = "家电",
            SubCategory = "洗衣机",
            Price = 1999,
            OriginalPrice = 2499,
            Stock = 100,
            InStock = true,
            SalesCount = 7800,
            Rating = 4.6,
            ReviewCount = 2100,
            Attributes = new[]
            {
                new ProductAttribute { Name = "容量", Value = "10kg" },
                new ProductAttribute { Name = "类型", Value = "滚筒" },
                new ProductAttribute { Name = "能效", Value = "一级" }
            },
            Tags = new[] { "大容量", "省水" },
            CreatedAt = DateTime.Now.AddMonths(-9),
            UpdatedAt = DateTime.Now
        },
        
        // ========== 平板类 ==========
        new()
        {
            SkuId = "TABLET-001",
            Title = "iPad Pro 11英寸 M2芯片平板电脑",
            SubTitle = "专业级pad 高清屏 绘图",
            Description = "Apple iPad Pro专业级tablet，M2芯片性能强，高清屏幕适合绘图设计",
            Brand = "苹果",
            BrandKeyword = "苹果 Apple iPad",
            Category = "平板",
            SubCategory = "平板电脑",
            Price = 6799,
            OriginalPrice = 7599,
            Stock = 70,
            InStock = true,
            SalesCount = 6500,
            Rating = 4.8,
            ReviewCount = 1900,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "11英寸" },
                new ProductAttribute { Name = "芯片", Value = "M2" },
                new ProductAttribute { Name = "存储", Value = "128GB" }
            },
            Tags = new[] { "专业", "绘图" },
            CreatedAt = DateTime.Now.AddMonths(-7),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "TABLET-002",
            Title = "华为MatePad Pro 11平板",
            SubTitle = "鸿蒙系统 办公娱乐tablet",
            Description = "华为旗舰平板电脑，鸿蒙系统生态完善，支持手写笔，办公娱乐两用pad",
            Brand = "华为",
            BrandKeyword = "华为 huawei HONOR",
            Category = "平板",
            SubCategory = "平板电脑",
            Price = 3499,
            OriginalPrice = 3999,
            Stock = 90,
            InStock = true,
            SalesCount = 4800,
            Rating = 4.7,
            ReviewCount = 1400,
            Attributes = new[]
            {
                new ProductAttribute { Name = "屏幕尺寸", Value = "11英寸" },
                new ProductAttribute { Name = "处理器", Value = "骁龙888" },
                new ProductAttribute { Name = "存储", Value = "256GB" }
            },
            Tags = new[] { "办公", "手写" },
            CreatedAt = DateTime.Now.AddMonths(-8),
            UpdatedAt = DateTime.Now
        },
        
        // 更多数据用于分页演示
        new()
        {
            SkuId = "PHONE-005",
            Title = "OPPO Find X7 拍照手机",
            SubTitle = "哈苏影像 超级快充",
            Description = "OPPO旗舰手机，哈苏影像系统，支持超级快充",
            Brand = "OPPO",
            Category = "手机",
            Price = 4499,
            Stock = 150,
            InStock = true,
            SalesCount = 5200,
            Rating = 4.6,
            CreatedAt = DateTime.Now.AddMonths(-3),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PHONE-006",
            Title = "vivo X100 Pro 影像旗舰手机",
            SubTitle = "蔡司镜头 长焦拍摄",
            Description = "vivo影像旗舰，蔡司光学镜头，长焦拍摄能力强",
            Brand = "vivo",
            Category = "手机",
            Price = 4999,
            Stock = 120,
            InStock = true,
            SalesCount = 4800,
            Rating = 4.7,
            CreatedAt = DateTime.Now.AddMonths(-4),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "PC-005",
            Title = "华硕天选4 游戏笔记本",
            SubTitle = "RTX4050 144Hz电竞屏",
            Description = "华硕天选游戏本，RTX4050显卡，144Hz高刷电竞屏幕",
            Brand = "华硕",
            Category = "电脑",
            Price = 6499,
            Stock = 80,
            InStock = true,
            SalesCount = 3600,
            Rating = 4.5,
            CreatedAt = DateTime.Now.AddMonths(-5),
            UpdatedAt = DateTime.Now
        },
        new()
        {
            SkuId = "APPLIANCE-005",
            Title = "美的三门冰箱 节能电冰箱",
            SubTitle = "风冷无霜 中门变温",
            Description = "美的三门冰箱，风冷无霜，中门变温设计，节能省电",
            Brand = "美的",
            Category = "家电",
            Price = 2499,
            Stock = 200,
            InStock = true,
            SalesCount = 6500,
            Rating = 4.5,
            CreatedAt = DateTime.Now.AddMonths(-11),
            UpdatedAt = DateTime.Now
        }
    };

    // 批量索引
    var bulkRequest = new BulkRequest()
    {
        Operations = new BulkOperationsCollection()
    };
    foreach (var product in products)
    {
        bulkRequest.Operations.Add(new BulkIndexOperation<Product>(product));
    }

    var response = await client.BulkAsync(bulkRequest);
    
    if (response.IsValidResponse)
    {
        Console.WriteLine("✅ 成功导入 {products.Count} 条商品数据");
        
        // 恢复刷新间隔
        //await client.Indices.CreateAsync("ecommerce_products", s => s
        //    .RefreshInterval(TimeSpan.FromSeconds(1))
        //);
        //await client.Index("")
    }
    else
    {
        Console.WriteLine($"❌ 导入失败: {response.DebugInformation}");
    }
}

#endregion

#region 测试执行

static async Task RunAllTestsAsync(ElasticsearchClient client)
{
    // 测试1：同义词搜索 - 搜"电脑"应匹配"笔记本"
    await Test1_SynonymSearchAsync(client);
    
    // 测试2：分页搜索
    await Test2_PaginationSearchAsync(client);
    
    // 测试3：聚合分析
    await Test3_AggregationAsync(client);
    
    // 测试4：组合筛选+同义词
    await Test4_FilteredSearchAsync(client);
    
    // 测试5：高亮显示
    await Test5_HighlightSearchAsync(client);
}

/// <summary>
/// 测试1：同义词搜索核心验证
/// </summary>
static async Task Test1_SynonymSearchAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n╔════════════════════════════════════════╗");
    Console.WriteLine("║  测试1: 同义词搜索验证                  ║");
    Console.WriteLine("╚════════════════════════════════════════╝");
    
    var testCases = new[]
    {
        ("手机", "移动电话,智能手机,cellphone"),
        ("电脑", "笔记本,PC,计算机,laptop"),
        ("电视机", "彩电,TV,television"),
        ("冰箱", "电冰箱,冷藏柜,fridge"),
        ("空调", "冷气,AC"),
    };

    foreach (var (keyword, synonyms) in testCases)
    {
        Console.WriteLine($"\n🔍 搜索: \"{keyword}\" (同义词: {synonyms})");
        
        var response = await client.SearchAsync<Product>(s => s
            .Size(3)
            .Query(q => q
                .MultiMatch(mm => mm
                    .Query(keyword)
                    .Fields(new[] { "title^3", "sub_title^2", "description" })
                )
            )
            .SourceIncludes(new[] { "sku_id", "title", "brand", "price", "category" })
        );

        Console.WriteLine($"   找到 {response.Total} 个结果：");
        foreach (var hit in response.Hits)
        {
            Console.WriteLine($"   • {hit.Source.Title}");
            Console.WriteLine($"     [{hit.Source.Brand}] ¥{hit.Source.Price} | {hit.Source.Category}");
        }
    }
}

/// <summary>
/// 测试2：分页搜索演示
/// </summary>
static async Task Test2_PaginationSearchAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n╔════════════════════════════════════════╗");
    Console.WriteLine("║  测试2: 分页搜索 (关键词: 华为)         ║");
    Console.WriteLine("╚════════════════════════════════════════╝");
    
    const int pageSize = 3;
    const string keyword = "华为";
    
    // 先获取总数
    var countResponse = await client.SearchAsync<Product>(s => s
        .Size(0)
        .Query(q => q
            .MultiMatch(mm => mm
                .Query(keyword)
                .Fields(new[] { "title^3", "sub_title^2", "description", "brand" })
            )
        )
    );
    
    var total = countResponse.Total;
    var totalPages = (int)Math.Ceiling((double)total / pageSize);
    
    Console.WriteLine("\n总结果: {total} 条，每页 {pageSize} 条，共 {totalPages} 页\n");
    
    // 遍历前3页
    for (int page = 1; page <= Math.Min(3, totalPages); page++)
    {
        var from = (page - 1) * pageSize;
        
        var response = await client.SearchAsync<Product>(s => s
            .From((int)from)
            .Size(pageSize)
            .Query(q => q
                .MultiMatch(mm => mm
                    .Query(keyword)
                    .Fields(new[] { "title^3", "sub_title^2", "description", "brand" })
                )
            )
            .Sort(s => s
                .Score(ss => ss.Order(SortOrder.Desc))
                .Field(f => f.SalesCount, fs => fs.Order(SortOrder.Desc))
            )
            .SourceIncludes(new[] { "sku_id", "title", "brand", "price", "sales_count" })
        );

        Console.WriteLine($"--- 第 {page}/{totalPages} 页 ---");
        foreach (var hit in response.Hits)
        {
            Console.WriteLine($"  {hit.Source.SkuId} | {hit.Source.Title}");
            Console.WriteLine($"     品牌:{hit.Source.Brand} 价格:¥{hit.Source.Price} 销量:{hit.Source.SalesCount}");
        }
        Console.WriteLine();
    }
}

/// <summary>
/// 测试3：聚合分析
/// </summary>
static async Task Test3_AggregationAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n╔════════════════════════════════════════╗");
    Console.WriteLine("║  测试3: 聚合分析 (搜索: 电器)           ║");
    Console.WriteLine("╚════════════════════════════════════════╝");
    
    var response = await client.SearchAsync<Product>(s => s
        .Size(0)  // 不返回文档，只返回聚合
        .Query(q => q
            .MultiMatch(mm => mm
                .Query("电脑")
                .Fields(new[] { "title", "category" })
            )
        )
        .Aggregations(a => a
            // 品牌分布
            .Terms("brand_stats", c=>
            {
                c.Field(x=>x.Brand).Size(10);
            })
            // 分类分布
            .Terms("category_stats", c=>
            {
                c.Field(x=>x.Category).Size(10);
            })
            // 价格统计
            .Stats("price_stats", c => c.Field(x => x.Price))
            // 价格区间分布
            .Histogram("price_ranges", c =>
            {
                c.Field(x => x.Price).Interval(2000);
            })
            // 库存状态
            .Terms("stock_status", c =>
            {
                c.Field(x => x.InStock).Size(2);
            })
            // 平均评分
            .Avg("avg_rating", c => c.Field(x => x.Rating))
        )
    );

    if (!response.IsValidResponse)
    {
        Console.WriteLine($"聚合失败: {response.DebugInformation}");
        return;
    }

    // 品牌分布
    Console.WriteLine("\n📊 品牌分布:");
    if (response.Aggregations?.TryGetValue("brand_stats", out var brandAgg) == true)
    {
        var terms = brandAgg as StringTermsAggregate;
        foreach (var bucket in terms?.Buckets ?? Enumerable.Empty<StringTermsBucket>())
        {
            Console.WriteLine($"   • {bucket.Key}: {bucket.DocCount} 件商品");
        }
    }

    // 价格统计
    Console.WriteLine("\n💰 价格统计:");
    if (response.Aggregations?.TryGetValue("price_stats", out var priceStats) == true)
    {
        var stats = priceStats as StatsAggregate;
        Console.WriteLine($"   • 平均: ¥{stats?.Avg:F2}");
        Console.WriteLine($"   • 最低: ¥{stats?.Min:F2}");
        Console.WriteLine($"   • 最高: ¥{stats?.Max:F2}");
    }

    // 价格区间
    Console.WriteLine("\n📈 价格区间分布:");
    if (response.Aggregations?.TryGetValue("price_ranges", out var priceRanges) == true)
    {
        var hist = priceRanges as HistogramAggregate;
        foreach (var bucket in hist?.Buckets ?? Enumerable.Empty<HistogramBucket>())
        {
            var rangeEnd = bucket.Key + 2000;
            Console.WriteLine($"   • ¥{bucket.Key}-{rangeEnd}: {bucket.DocCount} 件");
        }
    }

    // 平均评分
    if (response.Aggregations?.TryGetValue("avg_rating", out var avgRating) == true)
    {
        var avg = avgRating as AverageAggregate;
        Console.WriteLine($"\n⭐ 平均评分: {avg?.Value:F2}");
    }
}

/// <summary>
/// 测试4：组合筛选+同义词
/// </summary>
static async Task Test4_FilteredSearchAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n╔════════════════════════════════════════╗");
    Console.WriteLine("║  测试4: 组合筛选+同义词搜索             ║");
    Console.WriteLine("╚════════════════════════════════════════╝");
    
    Console.WriteLine("\n场景: 搜索\"电脑\"（同义词扩展）+ 品牌[华为,苹果] + 价格<10000");
    
    var response = await client.SearchAsync<Product>(s => s
        .Size(5)
        .Query(q => q
            .Bool(b => b
                .Must(m => m
                    .MultiMatch(mm => mm
                        .Query("电脑")
                        .Fields(new[] { "title^3", "sub_title^2", "description" })
                    )
                )
                .Filter(
                        f=>f.Terms(t=>t
                            .Field(p=>p.Brand)
                            .Terms(new TermsQueryField(new FieldValue[] { "华为", "苹果" }))
                        ) ,
                       f=>f.Range(r=>r
                            .NumberRange(p=>p.Field(f=>f.Price).Lt(10000))
                        )
                )
            )
        )
        .Sort(s => s
            .Score(ss => ss.Order(SortOrder.Desc))
            .Field(f => f.Price, fs => fs.Order(SortOrder.Asc))
        )
        .SourceIncludes(new[] { "sku_id", "title", "brand", "price", "category" })
    );

    Console.WriteLine($"\n找到 {response.Total} 个结果：");
    foreach (var hit in response.Hits)
    {
        Console.WriteLine($"  • [{hit.Source.Brand}] {hit.Source.Title}");
        Console.WriteLine($"    价格: ¥{hit.Source.Price} | 分类: {hit.Source.Category}");
    }
}

/// <summary>
/// 测试5：高亮显示
/// </summary>
static async Task Test5_HighlightSearchAsync(ElasticsearchClient client)
{
    Console.WriteLine("\n╔════════════════════════════════════════╗");
    Console.WriteLine("║  测试5: 搜索结果高亮显示                ║");
    Console.WriteLine("╚════════════════════════════════════════╝");
    
    Console.WriteLine("\n搜索: \"手机\"（应高亮显示 手机/移动电话/智能手机）");
    
    var response = await client.SearchAsync<Product>(s => s
        .Size(3)
        .Query(q => q
            .MultiMatch(mm => mm
                .Query("手机")
                .Fields(new[] { "title^3", "sub_title^2", "description" })
            )
        )
        .Highlight(h => h
            .PreTags(new[] { "<<HIGHLIGHT>>" })
            .PostTags(new[] { "<</HIGHLIGHT>>" })
            .Fields(f => f
                .Add("title", new HighlightField { FragmentSize = 100, NumberOfFragments = 1 })
                .Add("description", new HighlightField { FragmentSize = 80, NumberOfFragments = 2 })
            )
        )
        .SourceIncludes(new[] { "sku_id", "title", "brand", "price" })
    );

    foreach (var hit in response.Hits)
    {
        Console.WriteLine($"\n  📱 {hit.Source.Title} [{hit.Source.Brand}]");
        Console.WriteLine($"     价格: ¥{hit.Source.Price}");
        
        if (hit.Highlight?.ContainsKey("title") == true)
        {
            Console.WriteLine($"     标题高亮: {string.Join(" | ", hit.Highlight["title"])}");
        }
        if (hit.Highlight?.ContainsKey("description") == true)
        {
            Console.WriteLine($"     描述高亮: {string.Join(" | ", hit.Highlight["description"])}");
        }
    }
}

#endregion

#region 实体类

public class Product
{
    public string SkuId { get; set; }
    public string Title { get; set; }
    public string SubTitle { get; set; } 
    public string Description { get; set; } 
    public string Brand { get; set; }
    public string BrandKeyword { get; set; } 
    public string Category { get; set; } 
    public string SubCategory { get; set; } 
    public int Price { get; set; }
    public int OriginalPrice { get; set; }
    public int Stock { get; set; }
    public bool InStock { get; set; }
    public int SalesCount { get; set; }
    public double Rating { get; set; }
    public int ReviewCount { get; set; }
    public ProductAttribute[] Attributes { get; set; } = Array.Empty<ProductAttribute>();
    public string[] Tags { get; set; } = Array.Empty<string>();
    public DateTime CreatedAt { get; set; }
    public DateTime UpdatedAt { get; set; }
}

public class ProductAttribute
{
    public string Name { get; set; }
    public string Value { get; set; } 
}

#endregion