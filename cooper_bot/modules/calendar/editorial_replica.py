"""Independent execution of the shared media workflow in an additional QQ group."""
from dataclasses import dataclass

from cooper_bot.core.config import STATE_DIR
from cooper_bot.modules.calendar.editor_duty import EditorDutyService
from cooper_bot.modules.calendar.group_speech import GroupSpeechService
from cooper_bot.modules.calendar.submission import GROUP_ID, SubmissionService
from cooper_bot.modules.calendar.topic_reminder import TopicReminderService


@dataclass(frozen=True)
class EditorialReplica:
    group_id: int
    speech: GroupSpeechService
    editor_duty: EditorDutyService
    submission: SubmissionService
    topics: TopicReminderService


def create_replica(log, group_id, *, history, gateway, vision, roster_group_id=GROUP_ID, submission_labels=None):
    editor_duty = EditorDutyService(
        log, group_id=group_id, roster_group_id=roster_group_id,
        state_path=STATE_DIR / "editor_duty" / f"{group_id}.json",
    )
    return EditorialReplica(
        group_id=group_id,
        speech=GroupSpeechService(log, group_id=group_id, history_service=history),
        editor_duty=editor_duty,
        submission=SubmissionService(
            log, group_id=group_id, editor_duty=editor_duty, history=history, gateway=gateway, vision=vision,
            submission_tag=f"【疑似投稿·群{group_id}】", submission_labels=submission_labels,
        ),
        topics=TopicReminderService(
            log, replica_group_id=group_id, state_path=STATE_DIR / "topic_reminder" / f"{group_id}.json",
        ),
    )
