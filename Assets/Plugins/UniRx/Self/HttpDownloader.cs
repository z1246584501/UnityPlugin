using System;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;

/// <summary>
/// 下载 断点续传
/// </summary>
public class HttpDownloader : IDisposable
{
    ~HttpDownloader()
    {
        //try { responseStream?.Close(); } catch { }
        //try { fileStream?.Close(); } catch { }
        //try { response?.Close(); } catch { }
        //try { request?.Abort(); } catch { }
        //responseStream = null;
        //fileStream = null;
        //response = null;
        //request = null;
        //_pauseEvent?.Dispose();
        //_pauseEvent = null;
        //_downloadThread?.Abort();
        //_downloadThread = null;
        //GC.Collect();


        Dispose();
    }

    public enum DownloadStatus { None, Downloading, Paused, Completed, Canceled, Error }

    private string _url;
    private string _savePath;
    private string _tempPath;
    private Action _onComplete;
    private Action<ulong> _onProgress;
    private Action<float> _onSpeed;
    private Action<string> _onError;
    private Action<int> _onEnd;

    private volatile DownloadStatus _status = DownloadStatus.None;
    private ulong _totalSize;
    private ulong _downloadedSize;
    private DateTime _lastUpdateTime;
    private float _lastSpeed;

    private Thread _downloadThread;
    private ManualResetEventSlim _pauseEvent = new ManualResetEventSlim(true);

    private volatile bool _isCancelRequested = false;

    private const int RequestTimeout = 10000;
    private const int ReadWriteTimeout = 10000;
    private const int MaxRetryCount = 3;
    private const int RetryDelayMs = 1000;

    public DownloadStatus Status => _status;

    private Stream responseStream = null;
    private FileStream fileStream = null;
    private HttpWebResponse response = null;
    int redownloadCount = 0;
    HttpWebRequest request = null;

    #region new download feature

    private CancellationTokenSource _linkedCts;
    private CancellationTokenSource _timeoutCts;
    private const int ReadTimeout = 30000000;     

    private CancellationTokenSource _cts;
    private object _downloadLock = new object();

    private bool isDownloading = false;

    public void StartDownload(string url, string savePath,
      Action onComplete = null,
      Action<ulong> onProgress = null,
      Action<float> onSpeed = null,
      Action<string> onError = null,
      Action<int> onEnd = null)
    {
        isDownloading = true;
        lock (_downloadLock)
        {
            if (_status == DownloadStatus.Downloading) return;
            _url = url;
            _savePath = savePath;
            _tempPath = savePath + ".tmp";
            _onComplete = onComplete;
            _onProgress = onProgress;
            _onSpeed = onSpeed;
            _onError = onError;
            _onEnd = onEnd;
            _isCancelRequested = false;
            _downloadedSize = (ulong)GetTempFileSize();
            _status = DownloadStatus.Downloading;

            _cts?.Cancel();
            _linkedCts?.Cancel();
            _timeoutCts?.Cancel();
            CleanupResources();

            _cts = new CancellationTokenSource();
            var _endCalled = false;
            Task.Run(async () =>
            {
                try
                {
                    using (_cts.Token.Register(() =>
                    {
                        //_cts?.Cancel(); 会执行
                        CleanupResources(true);
                    }))
                    {
                        await DownloadCoreAsync(_cts.Token);
                        // if (!_endCalled)
                        {
                            _endCalled = true;
                            _onEnd?.Invoke(0);   
                        }
                    }
                }
                catch (OperationCanceledException) { }
                catch (Exception ex) { _onError?.Invoke(ex.Message); }
                finally
                {
                    CleanupResources(true);
                    _cts.Cancel();
                }

            }, _cts.Token);
        }
    }

    private void CleanupResources(bool isSetNull = false)
    {
        try { responseStream?.Close(); } catch { }
        try { fileStream?.Close(); } catch { }
        try { response?.Close(); } catch { }
        try { request?.Abort(); } catch { }
        if (isSetNull)
        {
            responseStream = null;
            fileStream = null;
            response = null;
            request = null;
        }
    }

    private async Task DownloadCoreAsync(CancellationToken userToken)
    {
        ServicePointManager.DefaultConnectionLimit = 512;
        ServicePointManager.Expect100Continue = false;

        _timeoutCts = new CancellationTokenSource(ReadTimeout);
        _linkedCts = CancellationTokenSource.CreateLinkedTokenSource(userToken);

        int retryCount = 0;
        const int BufferSize = 256 * 1024; // 256KB 缓冲区

        while (retryCount < MaxRetryCount && !_linkedCts.IsCancellationRequested)
        {
            try
            {
                request?.Abort();
                request = (HttpWebRequest)WebRequest.Create(_url);
                request.Timeout = RequestTimeout;
                request.ReadWriteTimeout = ReadWriteTimeout;
                request.KeepAlive = true; // 允许连接复用
                request.Proxy = null;

                // 断点续传
                if (_downloadedSize > 0)
                    request.AddRange((long)_downloadedSize);

                using var response = (HttpWebResponse)await request.GetResponseAsync();
                if (response == null)
                {
                    HandleError(null, ref retryCount);
                    return;
                }

                _totalSize = _downloadedSize + (ulong)response.ContentLength;

                if(_totalSize<=0L)
                {
                    //下载的dgsMedia 可能被删除
                    retryCount = 3;
                    HandleError(null, ref retryCount);
                    return;
                }
                using var responseStream = response.GetResponseStream();
                if (responseStream == null)
                {
                    HandleError(null, ref retryCount);
                    return;
                }

                Directory.CreateDirectory(Path.GetDirectoryName(_tempPath)!);

                // FileMode.OpenOrCreate + Seek 替代 Append
                using var fileStream = new FileStream(
                    _tempPath,
                    FileMode.OpenOrCreate,
                    FileAccess.Write,
                    FileShare.Read,
                    BufferSize,
                    FileOptions.Asynchronous | FileOptions.WriteThrough
                );
                fileStream.Seek((long)_downloadedSize, SeekOrigin.Begin);

                byte[] buffer = new byte[BufferSize];
                int bytesRead;
                int readRes = 0;
                long lastSampleBytes = 0;
                DateTime lastSpeedTime = DateTime.UtcNow;

                while ((bytesRead = await responseStream.ReadAsync(buffer, 0, buffer.Length, _linkedCts.Token)) > 0)
                {
                    try
                    {
                        await fileStream.WriteAsync(buffer.AsMemory(0, bytesRead), _linkedCts.Token);
                        _downloadedSize += (ulong)bytesRead;
                        speedSample += bytesRead;

                        var now = DateTime.UtcNow;
                        if ((now - lastSpeedTime).TotalSeconds >= 1.0)
                        {
                            _lastSpeed = (long)(speedSample / (now - lastSpeedTime).TotalSeconds);
                            _onSpeed?.Invoke(_lastSpeed);
                            speedSample = 0;
                            lastSpeedTime = now;
                        }

                        if ((now - _lastUpdateTime).TotalSeconds >= 0.1f)
                        {
                            _onProgress?.Invoke(_downloadedSize);
                            _lastUpdateTime = now;
                        }

                        // 校验下载大小
                        if (_downloadedSize > _totalSize)
                        {
                            _onError?.Invoke($"下载超出范围：{_downloadedSize}/{_totalSize}");
                            Cancel(true);
                            return;
                        }

                        if (_linkedCts.IsCancellationRequested)
                            break;
                    }
                    catch
                    {
                        _onProgress?.Invoke(0);
                        //手动删除 飞机相册资源后，会导致正在下载的Item 报错
                        retryCount = 3;
                        HandleError(null, ref retryCount);
                        return;
                    }
                }

                await fileStream.FlushAsync(_linkedCts.Token);

                if (_linkedCts.IsCancellationRequested)
                {
                    CleanupResources(false);
                    return;
                }

                //校验文件大小(不一致 下载 报错)
                ulong nowsize = (ulong)GetTempFileSize();
                if (_totalSize == nowsize)
                {
                    OnDownloadComplete();
                    return;
                }
                else
                {
                    //直接报错
                    retryCount = 3;
                    HandleError(null, ref retryCount);
                }
            }
            catch (TaskCanceledException)
            {
                if (_status != DownloadStatus.Paused)
                    HandleTimeout(ref retryCount, new TimeoutException("操作超时"));
            }
            catch (WebException ex) when (ex.Status == WebExceptionStatus.RequestCanceled)
            {
                if (_status != DownloadStatus.Paused)
                {
                    Cancel(false);
                    retryCount = MaxRetryCount + 1;
                    throw;
                }
            }
            catch (Exception ex)
            {
                if (_status != DownloadStatus.Paused)
                    HandleError(ex, ref retryCount);
            }
            finally
            {
                CleanupResources();
                isDownloading = false;
            }
        }

        if (_linkedCts.IsCancellationRequested && !isDownloading)
            CleanupResources(true);
    }


    private void OnDownloadComplete()
    {
        //将文件 写入指定目录
        //如果本地有之前的缓存，可能失败
        if (File.Exists(_savePath))
        {
            File.Delete(_savePath);
        }

        File.Move(_tempPath, _savePath);
        _onProgress?.Invoke(_totalSize);
        _status = DownloadStatus.Completed;
        _onComplete?.Invoke();
    }

    public bool TryForceUnlockFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                using (var fs = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None))
                {
                    fs.Dispose();
                    return true;
                }
            }
            return false;
        }
        catch
        {
            return false;
        }
    }

    private void HandleError(Exception ex, ref int retryCount)
    {
        if (retryCount++ < MaxRetryCount)
        {
            CleanupResources();
            //再次加载
            Task.Run(async () =>
            {
                await Task.Delay(RetryDelayMs);
                if (_status == DownloadStatus.Downloading )
                {
                    _status = DownloadStatus.None;
                    StartDownload(_url, _savePath, _onComplete, _onProgress, _onSpeed, _onError, _onEnd);
                }
            });
        }
        else
        {
            CleanupResources();
            _status = DownloadStatus.Error;
            _onError?.Invoke("Max retries exceeded.");
        }
    }

    // 带超时的异步读取
    private async Task<int> ReadWithTimeoutAsync(Stream stream, byte[] buffer, CancellationToken token)
    {
        var readTask = stream.ReadAsync(buffer, 0, buffer.Length, token);
        var timeoutTask = Task.Delay(RetryDelayMs, token);
        var completedTask = await Task.WhenAny(readTask, timeoutTask);
        if (completedTask == timeoutTask) throw new TimeoutException("读取数据超时");
        return await readTask;
    }

    // 超时后的重试逻辑
    private void HandleTimeout(ref int retryCount, Exception ex)
    {
        retryCount++;

        CleanupResources();
        if (retryCount >= MaxRetryCount)
        {
            _onError?.Invoke($"下载超时超过最大重试次数: {ex.Message}");
            _status = DownloadStatus.Error;
        }
        else
        {
            //Thread.Sleep(RetryDelayMs);
            //再次加载
            Task.Run(async () =>
            {
                await Task.Delay(RetryDelayMs);
                if (_status == DownloadStatus.Downloading)
                {
                    _status = DownloadStatus.None;
                    StartDownload(_url, _savePath, _onComplete, _onProgress, _onSpeed, _onError, _onEnd);
                }
            });
        }
    }

    long speedSample = 0;
    DateTime lastSpeedTime = DateTime.Now;
    // 更新进度和速度
    private async Task<int> UpdateProgress(int bytesRead, Action<int> callBack = null)
    {
        _downloadedSize += (ulong)bytesRead;
        speedSample += bytesRead;
        var now = DateTime.Now;
        if ((now - lastSpeedTime).TotalSeconds >= 1)
        {
            _lastSpeed = speedSample;
            speedSample = 0;
            lastSpeedTime = now;
            _onSpeed?.Invoke(_lastSpeed);
        }
        if ((now - _lastUpdateTime).TotalSeconds >= 0.1f)
        {
            _onProgress?.Invoke(_downloadedSize);
            _lastUpdateTime = now;
        }

        if (_downloadedSize > _totalSize)
        {
            _status = DownloadStatus.Error;
            //throw "downloadedSize is error";
            callBack?.Invoke(-1);
            _onError?.Invoke(_downloadedSize + "_downloadedSize is error." + bytesRead + ":" + _totalSize);
            //delete
            Cancel(true);
            return -1;
        }

        else
        {
            if (_downloadedSize == _totalSize)
            {
                callBack?.Invoke(1);

                return 1;
            }
        }
        await Task.Yield();
        return 0;
    }

    // 清理资源（Dispose模式）
    public void Dispose()
    {
        _cts?.Cancel();
        _linkedCts?.Cancel();
        _timeoutCts?.Cancel();
        CleanupResources(true);
    }

    // 整合后的暂停/恢复方法
    public void Pause()
    {
        _cts?.Cancel();
        _linkedCts?.Cancel();
        _timeoutCts?.Cancel();

        _status = DownloadStatus.Paused;
        //保存
        fileStream?.Flush();
        // 立即释放文件锁
        CleanupResources(false);
    }

    public void Resume()
    {
        //if (_status == DownloadStatus.Paused) 报错 也有可能需要重新 加载
        {
            _status = DownloadStatus.None;
            CleanupResources();
            StartDownload(_url, _savePath, _onComplete, _onProgress, _onSpeed, _onError, _onEnd);
        }
    }

    public void Cancel(bool isDeleteFile = false)
    {
        _isCancelRequested = true;
        _cts?.Cancel();
        _linkedCts?.Cancel();
        _timeoutCts?.Cancel();
        // 立即释放文件锁
        CleanupResources();
        _status = DownloadStatus.Canceled;
        if (isDeleteFile) CleanupFile(_tempPath);
    }

    private long GetTempFileSize()
    {
        return File.Exists(_tempPath) ? new FileInfo(_tempPath).Length : 0;
    }
    private void CleanupFile(string path)
    {
        try
        {
            fileStream?.Dispose();
            fileStream?.Close();
            fileStream = null;
            if (File.Exists(path)) File.Delete(path);
        }
        catch { }
    }

    #endregion

}

public enum DownloadState
{
    None,
    NotDownload,
    Downloading,
    Downloaded,
    DownloadPause,
    DownloadError,
}

