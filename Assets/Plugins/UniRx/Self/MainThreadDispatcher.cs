using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using UnityEngine;

public class MainThreadDispatcher : MonoBehaviour
{
    private static MainThreadDispatcher _instance;
    private static readonly ConcurrentQueue<Action> _actions = new ConcurrentQueue<Action>();
    private static int _queuedCount = 0;
    private void Awake()
    {
        DontDestroyOnLoad(this);
        _instance = this;
    }

    private void Start()
    {
        DGSTimer.Timer(0.5f, this, () =>
        {
           Debug.LogError(".....");
        });
    }
    
    /// <summary>
    /// 每帧最多处理的任务数，防止任务太多导致主线程卡顿。
    /// 根据实际情况调整，默认设置为 50。
    /// </summary>
    public int MaxActionsPerFrame = 50;
    
    
    public static void Enqueue(Action action)
    {
        if (action == null) return;

        _actions.Enqueue(action);
        Interlocked.Increment(ref _queuedCount);
    }

    private void Update()
    {
        int actionsProcessed = 0;
        // 每帧最多处理 MaxActionsPerFrame 个任务，防止队列过长造成主线程卡顿
        while (actionsProcessed < MaxActionsPerFrame && _queuedCount > 0)
        {
            if (_actions.TryDequeue(out var action))
            {
                // 减去队列计数（线程安全递减）
                Interlocked.Decrement(ref _queuedCount);
                try
                {
                    action?.Invoke();
                }
                catch (Exception ex)
                {
                    // 捕获异常，记录日志，防止因单个任务异常而阻塞后续任务
                   Debug.LogError("MainThreadDispatcher-- excute error: {ex}");
                }
                actionsProcessed++;
            }
            else
            {
                break;
            }
        }
    }
    
    public static void Clear()
    {
        while (_actions.TryDequeue(out _)) { }
        _queuedCount = 0;
    }
    
}