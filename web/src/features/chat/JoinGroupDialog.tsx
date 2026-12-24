import { useQueryClient } from '@tanstack/react-query';
import { App, Button, Form, Input, Modal } from 'antd';
import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { readableError } from '../../api/errors';
import { joinGroup } from '../../api/groups';
import { queryKeys } from '../../app/query-client';
import { useChatStore } from '../../stores/chat-store';
import { groupChatPath, ID_PATTERN } from './paths';

interface JoinGroupDialogProps {
  open: boolean;
  onClose: () => void;
}

interface JoinGroupValues {
  groupId: string;
}

/** 加入群聊：输入群号（群 ID） */
export function JoinGroupDialog({ open, onClose }: JoinGroupDialogProps) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [form] = Form.useForm<JoinGroupValues>();
  const [submitting, setSubmitting] = useState(false);

  async function submit(values: JoinGroupValues) {
    const groupId = Number(values.groupId);
    setSubmitting(true);
    try {
      const joined = await joinGroup(groupId);
      // 若曾退出或被本地删除过该群，加入后恢复正常状态
      useChatStore.getState().clearArchivedGroup(groupId);
      useChatStore.getState().clearHiddenSession(`group:${groupId}`);
      await queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
      void queryClient.invalidateQueries({ queryKey: queryKeys.group(groupId) });
      void queryClient.invalidateQueries({
        queryKey: queryKeys.history(`group:${groupId}`),
      });
      void queryClient.invalidateQueries({
        queryKey: queryKeys.unread(`group:${groupId}`),
      });
      message.success(joined.alreadyMember ? '你已在该群聊中' : '已加入群聊');
      onClose();
      navigate(groupChatPath(joined.groupId || groupId));
    } catch (error) {
      message.error(readableError(error, '加入群聊失败'));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Modal
      open={open}
      title="加入群聊"
      footer={null}
      onCancel={onClose}
      destroyOnHidden
      afterClose={() => form.resetFields()}
      width={420}
    >
      <Form
        form={form}
        layout="vertical"
        requiredMark={false}
        onFinish={(values) => void submit(values)}
        style={{ marginTop: 16 }}
      >
        <Form.Item
          label="群号 / 群 ID"
          name="groupId"
          extra="向群主或群成员获取群号"
          rules={[
            { required: true, message: '请输入群号' },
            { pattern: ID_PATTERN, message: '请输入正整数群号' },
          ]}
        >
          <Input inputMode="numeric" autoFocus placeholder="例如 12" />
        </Form.Item>
        <Button type="primary" htmlType="submit" block loading={submitting}>
          加入群聊
        </Button>
      </Form>
    </Modal>
  );
}
