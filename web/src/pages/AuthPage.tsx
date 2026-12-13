import { useMutation } from '@tanstack/react-query';
import { Alert, Button, Form, Input, Tag } from 'antd';
import { Lock, User } from 'lucide-react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { login, register } from '../api/auth';
import { readableError } from '../api/errors';
import { Logo } from '../components/Logo';
import { APP_NAME } from '../config';
import { useAuthStore } from '../stores/auth-store';
import { safeRedirect } from '../utils/redirect';
import './auth-page.css';

type Mode = 'login' | 'register';

const heroPoints = [
  { title: '单聊', text: '会话内严格递增序号，历史消息可向上翻页回看' },
  { title: '实时推送', text: 'WebSocket 长连接，对端在线即时送达' },
  { title: '可靠投递', text: 'ACK 确认 + client_msg_id 幂等，失败可安全重发' },
  { title: '未读计数', text: '服务端已读游标，会话列表显示未读条数' },
];

/** sql/schema.sql 中的演示账号，密码均为 123456 */
const demoAccounts = ['alice', 'bob', 'carol', 'dave'];

interface LoginForm {
  account: string;
  password: string;
}

interface RegisterForm extends LoginForm {
  name?: string;
  confirm: string;
}

export function AuthPage({ mode }: { mode: Mode }) {
  const navigate = useNavigate();
  const [params] = useSearchParams();
  const setSession = useAuthStore((state) => state.setSession);
  const [loginForm] = Form.useForm<LoginForm>();
  const redirect = safeRedirect(params.get('redirect'));
  const redirectQuery = params.get('redirect')
    ? `?redirect=${encodeURIComponent(params.get('redirect')!)}`
    : '';

  const loginMutation = useMutation({
    mutationFn: ({ account, password }: LoginForm) => login(account.trim(), password),
    onSuccess: (session) => {
      setSession(session);
      navigate(redirect, { replace: true });
    },
  });

  // 注册接口直接返回 token，即注册即登录
  const registerMutation = useMutation({
    mutationFn: (values: RegisterForm) =>
      register(values.account.trim(), values.password, values.name?.trim() || undefined),
    onSuccess: (session) => {
      setSession(session);
      navigate(redirect, { replace: true });
    },
  });

  const error = mode === 'login' ? loginMutation.error : registerMutation.error;
  const errorText = error
    ? readableError(error, mode === 'login' ? '登录失败，请稍后重试' : '注册失败，请检查填写内容')
    : null;

  return (
    <div className="auth-page">
      <header className="auth-topbar">
        <Link to="/" className="brand">
          <Logo size={26} />
          <span>{APP_NAME}</span>
        </Link>
      </header>

      <main className="auth-hero">
        <section className="auth-copy">
          <span className="eyebrow">C++20 · 实时消息推送</span>
          <h1 className="auth-title">{APP_NAME}</h1>
          <p className="auth-lead">
            基于 C++20 协程、WebSocket 与 Kafka 构建的消息推送系统，Comet 长连接接入，Logic
            统一鉴权与发号，Job 异步扇出与落盘。
          </p>
          <ul className="auth-points">
            {heroPoints.map((point) => (
              <li key={point.title}>
                <b>{point.title}</b>
                <span>{point.text}</span>
              </li>
            ))}
          </ul>
        </section>

        <section className="auth-card" aria-label={mode === 'login' ? '登录' : '注册'}>
          <h2>{mode === 'login' ? '登录账号' : '创建账号'}</h2>
          <p className="auth-card-sub">
            {mode === 'login' ? '欢迎回来，登录后继续收发消息' : '注册后即可开始单聊'}
          </p>

          {errorText ? (
            <Alert type="error" showIcon message={errorText} className="auth-alert" />
          ) : null}

          {mode === 'login' ? (
            <>
              <Form<LoginForm>
                form={loginForm}
                layout="vertical"
                requiredMark={false}
                onFinish={(values) => loginMutation.mutate(values)}
                disabled={loginMutation.isPending}
              >
                <Form.Item
                  label="账号"
                  name="account"
                  rules={[{ required: true, whitespace: true, message: '请输入账号' }]}
                >
                  <Input prefix={<User size={16} />} autoComplete="username" autoFocus />
                </Form.Item>
                <Form.Item
                  label="密码"
                  name="password"
                  rules={[{ required: true, message: '请输入密码' }]}
                >
                  <Input.Password prefix={<Lock size={16} />} autoComplete="current-password" />
                </Form.Item>
                <Button type="primary" htmlType="submit" block loading={loginMutation.isPending}>
                  登录
                </Button>
              </Form>
              <div className="auth-demo">
                <span>演示账号：</span>
                {demoAccounts.map((account) => (
                  <Tag
                    key={account}
                    onClick={() => loginForm.setFieldsValue({ account, password: '123456' })}
                  >
                    {account}
                  </Tag>
                ))}
                <span>密码 123456</span>
              </div>
            </>
          ) : (
            <Form<RegisterForm>
              layout="vertical"
              requiredMark={false}
              onFinish={(values) => registerMutation.mutate(values)}
              disabled={registerMutation.isPending}
            >
              <Form.Item
                label="账号"
                name="account"
                extra="3–32 位字母、数字或下划线"
                rules={[
                  { required: true, message: '请输入账号' },
                  { pattern: /^[A-Za-z0-9_]{3,32}$/, message: '账号为 3–32 位字母、数字或下划线' },
                ]}
              >
                <Input autoComplete="username" autoFocus />
              </Form.Item>
              <Form.Item
                label="昵称（可选）"
                name="name"
                rules={[{ max: 32, message: '昵称最多 32 个字符' }]}
              >
                <Input autoComplete="nickname" placeholder="不填则与账号相同" />
              </Form.Item>
              <Form.Item
                label="密码"
                name="password"
                rules={[
                  { required: true, message: '请输入密码' },
                  { min: 6, max: 64, message: '密码长度为 6–64 个字符' },
                ]}
              >
                <Input.Password autoComplete="new-password" />
              </Form.Item>
              <Form.Item
                label="确认密码"
                name="confirm"
                dependencies={['password']}
                rules={[
                  { required: true, message: '请再次输入密码' },
                  ({ getFieldValue }) => ({
                    validator: (_, value) =>
                      !value || value === getFieldValue('password')
                        ? Promise.resolve()
                        : Promise.reject(new Error('两次输入的密码不一致')),
                  }),
                ]}
              >
                <Input.Password autoComplete="new-password" />
              </Form.Item>
              <Button type="primary" htmlType="submit" block loading={registerMutation.isPending}>
                注册并登录
              </Button>
            </Form>
          )}

          <p className="auth-switch">
            {mode === 'login' ? (
              <>
                还没有账号？<Link to={`/register${redirectQuery}`}>立即注册</Link>
              </>
            ) : (
              <>
                已有账号？<Link to={`/login${redirectQuery}`}>直接登录</Link>
              </>
            )}
          </p>
        </section>
      </main>
    </div>
  );
}
