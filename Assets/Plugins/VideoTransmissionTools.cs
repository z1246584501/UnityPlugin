using System.Collections;
using System.Collections.Generic;
using UnityEngine;

/// <summary>
/// 图传工具类
/// </summary>
public static class VideoTransmissionTools
{
    private static AndroidJavaClass renderPlugin = null;
    public static void StartRender()
    {
        Debug.Log("StartRender");
        if (!Application.isMobilePlatform)
            return;

        AndroidJavaClass unityPlayer = new AndroidJavaClass("com.unity3d.player.UnityPlayer");
        AndroidJavaObject currentActivity = unityPlayer.GetStatic<AndroidJavaObject>("currentActivity");

        if (currentActivity != null)
        {
            renderPlugin = new AndroidJavaClass("com.framework.mediacodec.CodecRenerThread");
            renderPlugin.CallStatic("start", currentActivity);
        }
        else
        {
            Debug.LogError("Failed to get the Android Context.");
        }
    }

    public static void StopRender()
    {
        Debug.Log("StopRender");
        if (!Application.isMobilePlatform)
            return;

        if (renderPlugin != null)
        {
            renderPlugin.CallStatic("unStart");
        }
        else
        {
            Debug.LogError("Failed to get screenHelper.");
        }
    }
}
