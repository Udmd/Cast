import { Button } from 'antd';
import { Compass } from 'lucide-react';
import { Link, useNavigate } from 'react-router-dom';
import { Logo } from '../components/Logo';
import { APP_NAME } from '../config';
import './not-found.css';

export function NotFoundPage() {
  const navigate = useNavigate();
  return (
    <div className="not-found">
      <Link to="/" className="brand">
        <Logo size={26} />
        <span>{APP_NAME}</span>
      </Link>
      <div className="not-found-card">
        <span className="icon-tile">
          <Compass size={20} />
        </span>
        <p className="not-found-code">404</p>
        <h1>页面不存在</h1>
        <p>你访问的地址可能已被移动或删除。</p>
        <Button type="primary" onClick={() => navigate('/')}>
          返回首页
        </Button>
      </div>
    </div>
  );
}
