using System;
using System.Collections.Generic;

/// <summary>
/// ��������ʱ���¼��ַ�
/// </summary>
/// <typeparam name="EVENT_TYPE"></typeparam>
/// <typeparam name="PARAMETER"></typeparam>
public sealed class EventDispatcher<EVENT_TYPE, PARAMETER>
{
    private EventDispatcher() { }
    readonly static Dictionary<EVENT_TYPE, Action<PARAMETER>> _delegates = new Dictionary<EVENT_TYPE, Action<PARAMETER>>();
    public static void AddListener(EVENT_TYPE eventType, Action<PARAMETER> eventCallback)
    {
        if (_delegates.ContainsKey(eventType))
            _delegates[eventType] += eventCallback;
        else
            _delegates[eventType] = eventCallback;
    }
    /// <summary>
    /// ֻ���ӵ����¼�����ֹ�����˶��
    /// </summary>
    /// <param name="eventType"></param>
    /// <param name="eventCallback"></param>
    public static void AddListenerSingle(EVENT_TYPE eventType, Action<PARAMETER> eventCallback)
    {
        _delegates[eventType] = eventCallback;
    }

    public static void RemoveListenerSingle(EVENT_TYPE eventType, Action<PARAMETER> eventCallback)
    {
        if (_delegates.ContainsKey(eventType))
        {
            _delegates[eventType] = null;
            _delegates.Remove(eventType);
        }
    }

    public static void RemoveListener(EVENT_TYPE eventType, Action<PARAMETER> eventCallback)
    {
        if (_delegates.ContainsKey(eventType))
            _delegates[eventType] -= eventCallback;
    }
    public static void DispatchEvent(EVENT_TYPE eventType, PARAMETER param)
    {
        if (_delegates.ContainsKey(eventType))
        {
            if (_delegates[eventType] != null)
                _delegates[eventType](param);
        }
    }
}