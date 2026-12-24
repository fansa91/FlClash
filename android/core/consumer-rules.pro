-keep class com.follow.clash.core.mobile.** { *; }
# gomobile's C support looks up go.Seq$Ref / go.Seq$GoObject by hardcoded name.
-keep class go.** { *; }
-keep class com.follow.clash.core.FrameReceiver { *; }
-keep class com.follow.clash.core.PlatformHost { *; }
