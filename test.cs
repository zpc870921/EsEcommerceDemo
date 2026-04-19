using Elastic.Clients.Elasticsearch;
using Elastic.Clients.Elasticsearch.IndexManagement;
using System.Threading.Tasks;

class Test {
    public static async Task F(ElasticsearchClient client) {
        //await client.Indices.UpdateSettingsAsync("ecommerce_products", s => s.RefreshInterval(System.TimeSpan.FromSeconds(1)));
    }
}