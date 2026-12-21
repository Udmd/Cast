import { Suspense, lazy, type ReactNode } from 'react';
import {
  Navigate,
  Outlet,
  RouterProvider,
  createBrowserRouter,
  useLocation,
} from 'react-router-dom';
import { LoadingState } from '../components/LoadState';
import { AppLayout } from '../layouts/AppLayout';
import { isSessionValid, useAuthStore } from '../stores/auth-store';
import { HOME_PATH, loginPathFor, safeRedirect } from '../utils/redirect';

const AuthPage = lazy(() => import('../pages/AuthPage').then((m) => ({ default: m.AuthPage })));
const MessagesPage = lazy(() =>
  import('../pages/MessagesPage').then((m) => ({ default: m.MessagesPage })),
);
const NotFoundPage = lazy(() =>
  import('../pages/NotFoundPage').then((m) => ({ default: m.NotFoundPage })),
);

function Lazy({ children }: { children: ReactNode }) {
  return <Suspense fallback={<LoadingState label="正在打开页面…" />}>{children}</Suspense>;
}

/** 需要登录：会话失效时跳转 /login?redirect=<当前地址>；主动退出则直接 /login */
function ProtectedRoute() {
  const session = useAuthStore((state) => state.session);
  const loggedOut = useAuthStore((state) => state.loggedOut);
  const location = useLocation();
  if (!isSessionValid(session)) {
    return <Navigate to={loggedOut ? '/login' : loginPathFor(location)} replace />;
  }
  return <Outlet />;
}

/**
 * 已登录用户访问登录/注册页时直接进入应用。
 * 登录成功后 setSession 会先让这里重新渲染，所以同样要遵循 ?redirect=，否则会覆盖登录页的跳转。
 */
function GuestRoute() {
  const session = useAuthStore((state) => state.session);
  const location = useLocation();
  if (!isSessionValid(session)) return <Outlet />;
  const redirect = new URLSearchParams(location.search).get('redirect');
  return <Navigate to={safeRedirect(redirect)} replace />;
}

const lazyRoute = (path: string, element: ReactNode) => ({
  path,
  element: <Lazy>{element}</Lazy>,
});

export const router = createBrowserRouter([
  {
    element: <GuestRoute />,
    children: [
      lazyRoute('/login', <AuthPage mode="login" />),
      lazyRoute('/register', <AuthPage mode="register" />),
    ],
  },
  {
    element: <ProtectedRoute />,
    children: [
      {
        element: <AppLayout />,
        children: [
          { index: true, element: <Navigate to={HOME_PATH} replace /> },
          lazyRoute('/chat', <MessagesPage />),
          lazyRoute('/chat/user/:peerId', <MessagesPage />),
          lazyRoute('/chat/group/:groupId', <MessagesPage />),
        ],
      },
    ],
  },
  lazyRoute('*', <NotFoundPage />),
]);

export function AppRouter() {
  return <RouterProvider router={router} />;
}
