//! 服务端建房转场；Host 不支持时明确报错，不创建伪造的线上操作。
use crate::{RoomContext, with_room_host};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoomSwitchRequest {
    pub request_id: String,
    pub match_key: String,
    pub role_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct RoomSwitchOrigin {
    pub switch_id: String,
    pub source_room_id: String,
    pub role_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct RoomSwitchStatus {
    pub switch_id: String,
    pub phase: String,
    pub source_room_id: String,
    pub target_room_id: Option<String>,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomSwitchOperation {
    pub switch_id: String,
}

impl RoomSwitchRequest {
    /// 固定请求名单；重复角色和非法输入在 Host 操作之前拒绝。
    pub fn normalized(mut self) -> Result<Self, String> {
        fn valid(id: &str) -> bool {
            !id.is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
        }
        if !valid(&self.request_id)
            || !valid(&self.match_key)
            || self.role_ids.is_empty()
            || self.role_ids.len() > 50
            || self.role_ids.iter().any(|id| !valid(id))
        {
            return Err("ROOM_SWITCH_INVALID_REQUEST".into());
        }
        self.role_ids.sort();
        if self.role_ids.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err("ROOM_SWITCH_DUPLICATE_MEMBER".into());
        }
        Ok(self)
    }
}

impl RoomSwitchOperation {
    /// 读取当前权威进度，提交中不等于已受理或完成。
    pub fn poll(&self) -> Result<RoomSwitchStatus, String> {
        let raw = with_room_host(|host| host.room_switch_poll(&self.switch_id))?;
        serde_json::from_str(&raw).map_err(|_| "ROOM_SWITCH_RESPONSE_INVALID".into())
    }
}

impl RoomContext {
    /// 创建独立房间并自动转移当前房间的指定成员，不阻塞 tick。
    pub fn create_room_and_transfer(
        &self,
        request: RoomSwitchRequest,
    ) -> Result<RoomSwitchOperation, String> {
        let raw = serde_json::to_string(&request.normalized()?)
            .map_err(|_| "ROOM_SWITCH_INVALID_REQUEST".to_string())?;
        let switch_id = with_room_host(|host| host.room_switch_start(&raw))?;
        Ok(RoomSwitchOperation { switch_id })
    }

    /// 读取平台注入的原始创建来源；普通作者参数不构成转场来源。
    pub fn switch_origin(&self) -> Result<Option<RoomSwitchOrigin>, String> {
        #[derive(Deserialize)]
        struct Launch {
            room_switch: Option<RoomSwitchOrigin>,
        }
        let launch: Launch = serde_json::from_str(&self.launch_context_json)
            .map_err(|_| "ROOM_SWITCH_CONTEXT_INVALID".to_string())?;
        if let Some(origin) = launch.room_switch.as_ref() {
            let request = RoomSwitchRequest {
                request_id: "origin".into(),
                match_key: "origin".into(),
                role_ids: origin.role_ids.clone(),
            };
            if origin.switch_id.is_empty()
                || origin.source_room_id.is_empty()
                || request.normalized().is_err()
            {
                return Err("ROOM_SWITCH_CONTEXT_INVALID".into());
            }
        }
        Ok(launch.room_switch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn normalizes_five_players_and_rejects_duplicates() {
        let request = RoomSwitchRequest {
            request_id: "round-1".into(),
            match_key: "battle".into(),
            role_ids: (1..=5).rev().map(|i| format!("p{i}")).collect(),
        };
        let mut normalized = request.normalized().unwrap();
        assert_eq!(normalized.role_ids, vec!["p1", "p2", "p3", "p4", "p5"]);
        normalized.role_ids.push("p1".into());
        assert_eq!(
            normalized.normalized().unwrap_err(),
            "ROOM_SWITCH_DUPLICATE_MEMBER"
        );
    }
}
