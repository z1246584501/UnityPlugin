using System;
using UniRx;
using UnityEngine;

public class DGSTimer
{
    /// <summary>
    /// 掩饰操作定时器
    /// </summary>
    /// <param name="second"></param>
    /// <param name="behaviour"></param>
    /// <param name="finishcallback"></param>
    /// <returns></returns>
    public static IDisposable DelayTimerBySecond(float second,MonoBehaviour behaviour, Action finishcallback)
    {
        return Observable.ReturnUnit()
            .Delay(System.TimeSpan.FromSeconds(second))
            .Subscribe(_ =>
            {
                finishcallback.Invoke();
            })
            .AddTo(behaviour);
    }
    
    /// <summary>
    /// 倒计时定时器，固定1秒回调一次
    /// </summary>
    /// <param name="seconds"></param>
    /// <param name="behaviour"></param>
    /// <param name="currentCallback"></param>
    /// <param name="finishcallback"></param>
    /// <returns></returns>
    public static IDisposable Countdown(int seconds, MonoBehaviour behaviour,Action<int> currentCallback, Action finishcallback)
    {
        return Observable
            .Timer(System.TimeSpan.Zero, System.TimeSpan.FromSeconds(1)) 
            .Select(x => seconds - (int)x) 
            .TakeWhile(remainingTime => remainingTime >= 0)
            .Subscribe(remainingTime =>
                {
                    currentCallback?.Invoke(remainingTime);
                },
                () =>
                {
                    finishcallback?.Invoke();
                })
            .AddTo(behaviour); 
    }
    /// <summary>
    /// 倒计时定时器
    /// </summary>
    /// <param name="seconds"></param>
    /// <param name="time"></param>
    /// <param name="behaviour"></param>
    /// <param name="currentCallback"></param>
    /// <param name="finishcallback"></param>
    /// <returns></returns>
    public static IDisposable CountdownBySeconds(float seconds, float time, MonoBehaviour behaviour,Action<float> currentCallback, Action finishcallback)
    {
        return Observable
            .Timer(System.TimeSpan.Zero, System.TimeSpan.FromSeconds(time)) 
            .Select(x => seconds - (int)x) 
            .TakeWhile(remainingTime => remainingTime >= 0)
            .Subscribe(remainingTime =>
                {
                    currentCallback.Invoke(remainingTime);
                },
                () =>
                {
                    finishcallback.Invoke();
                })
            .AddTo(behaviour); 
    }

    /// <summary>
    /// 间隔触发定时器
    /// </summary>
    /// <param name="seconds"></param>
    /// <param name="behaviour"></param>
    /// <param name="callback"></param>
    /// <returns></returns>
    public static IDisposable Timer(float seconds,MonoBehaviour behaviour,Action callback)
    {
        return Observable.Interval(System.TimeSpan.FromSeconds(seconds)) // 每seconds秒触发一次
            .Subscribe(count =>
            {
                callback.Invoke();
            }).AddTo(behaviour); // 自动解绑
    }
    
    
    /// <summary>
    /// 下一帧执行
    /// </summary>
    /// <param name="action"></param>
    /// <returns></returns>
    public static IDisposable RunNextFrame(Action action)
    {
        return Observable
            .NextFrame()
            .Subscribe(_ => action?.Invoke());
    }
    
    public static IDisposable RunNextFrameV2(Action action)
    {
        return Observable
            .EveryUpdate()
            .First() // 只取第一帧
            .Subscribe(_ => action?.Invoke());
    }
    
    public static IDisposable RunNextFrameV3(Action action)
    {
        return Observable
            .ReturnUnit()
            .ObserveOn(Scheduler.Immediate)
            .Subscribe(_ => action?.Invoke());
    }


}