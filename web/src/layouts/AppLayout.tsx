import { Button, Drawer, Dropdown, Menu, type MenuProps } from 'antd';
import { LogOut, Menu as MenuIcon, MessagesSquare } from 'lucide-react';
import { useState } from 'react';
import { Link, Outlet, useLocation, useNavigate } from 'react-router-dom';
import { signOut } from '../app/sign-out';
import { Avatar } from '../components/Avatar';
import { Logo } from '../components/Logo';
import { APP_NAME } from '../config';
import { ConnectionBadge } from '../features/chat/ConnectionBadge';
import { RealtimeProvider } from '../realtime/RealtimeProvider';
import { useSession } from '../stores/auth-store';
import { HOME_PATH } from '../utils/redirect';
import './app-layout.css';

/** 基础版只有消息一个入口 */
const navItems = [{ key: '/chat', label: '消息', icon: MessagesSquare }];

function SideNav({ onNavigate }: { onNavigate?: () => void }) {
  const location = useLocation();
  const navigate = useNavigate();
  const items: MenuProps['items'] = navItems.map(({ key, label, icon: Icon }) => ({
    key,
    label,
    icon: <Icon size={18} strokeWidth={1.8} />,
  }));
  const selected = navItems.find((item) => location.pathname.startsWith(item.key))?.key;
  return (
    <Menu
      className="side-menu"
      mode="inline"
      items={items}
      selectedKeys={selected ? [selected] : []}
      onClick={({ key }) => {
        navigate(key);
        onNavigate?.();
      }}
    />
  );
}

function AccountMenu() {
  const session = useSession();
  return (
    <Dropdown
      trigger={['click']}
      placement="bottomRight"
      popupRender={() => (
        <div className="account-menu" role="menu">
          <div className="account-menu-head">
            <strong>{session.name}</strong>
            <span>
              @{session.account} · UID {session.userId}
            </span>
          </div>
          <button type="button" className="account-menu-item" onClick={signOut}>
            <LogOut size={16} />
            退出登录
          </button>
        </div>
      )}
    >
      <button type="button" className="account-button" aria-label="账号菜单">
        <Avatar name={session.name} size={28} />
        <span className="account-name">{session.name}</span>
      </button>
    </Dropdown>
  );
}

export function AppLayout() {
  const [drawerOpen, setDrawerOpen] = useState(false);

  return (
    <RealtimeProvider>
      <div className="app-shell">
        <header className="topbar">
          <Button
            className="mobile-menu-button"
            type="text"
            aria-label="打开导航"
            icon={<MenuIcon size={20} />}
            onClick={() => setDrawerOpen(true)}
          />
          <Link to={HOME_PATH} className="brand">
            <Logo size={26} />
            <span>{APP_NAME}</span>
          </Link>
          <span className="spacer" />
          <ConnectionBadge />
          <AccountMenu />
        </header>

        <div className="app-body">
          <aside className="sidebar" aria-label="主导航">
            <SideNav />
          </aside>
          <main className="content">
            <div className="content-inner">
              <Outlet />
            </div>
          </main>
        </div>

        <Drawer
          className="nav-drawer"
          placement="left"
          width={248}
          open={drawerOpen}
          onClose={() => setDrawerOpen(false)}
          title={
            <span className="brand">
              <Logo size={24} />
              <span>{APP_NAME}</span>
            </span>
          }
        >
          <SideNav onNavigate={() => setDrawerOpen(false)} />
        </Drawer>
      </div>
    </RealtimeProvider>
  );
}
