import { Button, Form, Input, Modal } from 'antd';
import { useNavigate } from 'react-router-dom';
import { ID_PATTERN, userChatPath } from './paths';

interface StartChatDialogProps {
  open: boolean;
  onClose: () => void;
  selfId: number;
}

/** 发起私聊：输入对方 UID */
export function StartChatDialog({ open, onClose, selfId }: StartChatDialogProps) {
  const navigate = useNavigate();
  const [form] = Form.useForm<{ id: string }>();

  function submit({ id }: { id: string }) {
    onClose();
    navigate(userChatPath(Number(id)));
  }

  return (
    <Modal
      open={open}
      title="发起私聊"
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
        onFinish={submit}
        style={{ marginTop: 16 }}
      >
        <Form.Item
          label="对方用户 ID"
          name="id"
          extra="对方的 UID 可在其头像菜单中查看"
          rules={[
            { required: true, message: '请输入用户 ID' },
            { pattern: ID_PATTERN, message: '请输入正整数' },
            {
              validator: (_, value) =>
                Number(value) === selfId
                  ? Promise.reject(new Error('不能和自己聊天'))
                  : Promise.resolve(),
            },
          ]}
        >
          <Input inputMode="numeric" autoFocus placeholder="例如 2" />
        </Form.Item>
        <Button type="primary" htmlType="submit" block>
          开始聊天
        </Button>
      </Form>
    </Modal>
  );
}
