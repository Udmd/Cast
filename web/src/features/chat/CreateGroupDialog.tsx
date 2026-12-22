import { useQueryClient } from '@tanstack/react-query';
import { App, Button, Form, Input, Modal } from 'antd';
import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { readableError } from '../../api/errors';
import { createGroup } from '../../api/groups';
import { queryKeys } from '../../app/query-client';
import { parseMemberIds } from './group-utils';
import { groupChatPath } from './paths';

interface CreateGroupDialogProps {
  open: boolean;
  onClose: () => void;
  selfId: number;
}

interface CreateGroupValues {
  name: string;
  memberIds?: string;
}

/** 发起群聊：填写群名称与初始成员 UID */
export function CreateGroupDialog({ open, onClose, selfId }: CreateGroupDialogProps) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [form] = Form.useForm<CreateGroupValues>();
  const [submitting, setSubmitting] = useState(false);

  async function submit(values: CreateGroupValues) {
    const name = values.name.trim();
    const { ids } = parseMemberIds(values.memberIds ?? '', selfId);
    setSubmitting(true);
    try {
      const group = await createGroup({ name, memberIds: ids });
      await queryClient.invalidateQueries({ queryKey: queryKeys.singleSessions });
      message.success('群聊已创建');
      onClose();
      navigate(groupChatPath(group.groupId));
    } catch (error) {
      message.error(readableError(error, '创建群聊失败'));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Modal
      open={open}
      title="发起群聊"
      footer={null}
      onCancel={onClose}
      destroyOnHidden
      afterClose={() => form.resetFields()}
      width={460}
    >
      <Form
        form={form}
        layout="vertical"
        requiredMark={false}
        onFinish={(values) => void submit(values)}
        style={{ marginTop: 16 }}
      >
        <Form.Item
          label="群名称"
          name="name"
          rules={[
            {
              validator: (_, value?: string) => {
                const name = (value ?? '').trim();
                if (!name) return Promise.reject(new Error('请输入群名称'));
                if (name.length > 64) return Promise.reject(new Error('群名称最多 64 个字符'));
                return Promise.resolve();
              },
            },
          ]}
        >
          <Input autoFocus maxLength={64} showCount placeholder="例如 项目讨论组" />
        </Form.Item>
        <Form.Item
          label="成员用户 ID"
          name="memberIds"
          extra="多个 UID 用逗号、空格或换行分隔，可留空（仅自己）"
          rules={[
            {
              validator: (_, value?: string) => {
                const { invalid } = parseMemberIds(value ?? '', selfId);
                if (invalid.length > 0) {
                  return Promise.reject(new Error(`无效的用户 ID：${invalid.join('、')}`));
                }
                return Promise.resolve();
              },
            },
          ]}
        >
          <Input.TextArea
            rows={4}
            placeholder="例如 2, 3, 4"
            autoSize={{ minRows: 3, maxRows: 8 }}
          />
        </Form.Item>
        <Button type="primary" htmlType="submit" block loading={submitting}>
          创建群聊
        </Button>
      </Form>
    </Modal>
  );
}
