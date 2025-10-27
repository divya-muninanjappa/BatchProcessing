namespace TestProject
{
    using System.Diagnostics;
    using Xunit;
    public class UnitTest
    {
        
        [Fact]
        public async Task Should_Process_Multiple_Workers_Under_2Seconds()
        {
            var processor = new BatchingProcessor();
            var tasks = new List<Task<Result>>();
            var stopwatch = Stopwatch.StartNew();

            for (int i = 0; i < 4; i++)
            {
                var data = new DataObject { Id = i };
                tasks.Add(processor.ProcessAsync(data));
                await Task.Delay(200); // simulate random arrival
            }

            var results = await Task.WhenAll(tasks);
            stopwatch.Stop();

            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(2));
            Assert.Equal(4, results.Length);
            Assert.All(results, r => Assert.StartsWith("Processed", r.Message));
        }
    }

}

