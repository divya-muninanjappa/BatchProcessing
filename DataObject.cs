namespace TestProject
{
    using System.Collections.Concurrent;
    using System.Threading.Tasks;
    public class DataObject
    {
        public int Id { get; set; }
    }

    public class Result
    {
        public int DataId { get; set; }
        public string Message { get; set; }
    }

    public sealed class DataProcessor
    {
        private static readonly Lazy<DataProcessor> _instance = new Lazy<DataProcessor>(() => new DataProcessor());
        public static DataProcessor Instance => _instance.Value;
        private DataProcessor() { }

        private readonly object _lock = new object();

        public Result[] ProcessData(DataObject[] data)
        {
            lock (_lock)
            {
                Thread.Sleep(1000); // simulate GPU delay
                return data.Select(d => new Result { DataId = d.Id, Message = $"Processed {d.Id}" }).ToArray();
            }
        }
    }

    public class BatchingProcessor
    {
        private readonly object _batchLock = new object();
        private readonly List<(DataObject data, TaskCompletionSource<Result> tcs)> _currentBatch = new();
        private readonly Timer _timer;
        private readonly int _maxBatchSize = 4;
        private readonly TimeSpan _maxWaitTime = TimeSpan.FromSeconds(1);

        public BatchingProcessor()
        {
            _timer = new Timer(OnTimerElapsed, null, Timeout.Infinite, Timeout.Infinite);
        }

        public Task<Result> ProcessAsync(DataObject data)
        {
            var tcs = new TaskCompletionSource<Result>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_batchLock)
            {
                _currentBatch.Add((data, tcs));

                if (_currentBatch.Count == 1)
                {
                    // Start 1s timer for the batch
                    _timer.Change(_maxWaitTime, Timeout.InfiniteTimeSpan);
                }

                if (_currentBatch.Count >= _maxBatchSize)
                {
                    _timer.Change(Timeout.Infinite, Timeout.Infinite);
                    ProcessBatch(_currentBatch.ToList());
                    _currentBatch.Clear();
                }
            }
            return tcs.Task;
        }

        private void OnTimerElapsed(object? state)
        {
            lock (_batchLock)
            {
                if (_currentBatch.Count > 0)
                {
                    ProcessBatch(_currentBatch.ToList());
                    _currentBatch.Clear();
                }
            }
        }

        private void ProcessBatch(List<(DataObject data, TaskCompletionSource<Result> tcs)> batch)
        {
            var results = DataProcessor.Instance.ProcessData(batch.Select(x => x.data).ToArray());
            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].tcs.SetResult(results[i]);
            }
        }
    }
}
