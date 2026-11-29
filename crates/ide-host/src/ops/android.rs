//! Android devices and Logcat through the `ide-android` crate.
use crate::Host;
use crate::ops::Channel;
use ide_android::{AndroidDevice, LogcatLine};
use ide_command::command;
use ide_core::{IdeResult, RequestId};

#[command(trust = always)]
pub async fn android_devices(host: &Host) -> IdeResult<Vec<AndroidDevice>> {
    host.blocking(ide_android::devices).await
}

#[command(trust = outside_restricted)]
pub async fn android_logcat(
    host: &Host,
    window: &str,
    request: RequestId,
    serial: String,
    clear: bool,
    on_lines: Channel<Vec<LogcatLine>>,
) -> IdeResult<()> {
    let cancel = host.begin_project_read_request(window, request);
    let result = host
        .blocking(move || {
            ide_android::logcat(&serial, clear, &cancel, &mut |batch| {
                let _ = on_lines.send(batch);
            })
        })
        .await;
    host.end_request(request);
    result
}

ide_command::domain!(android: android_devices, android_logcat);
