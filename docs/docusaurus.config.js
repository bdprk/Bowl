// @ts-check

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'Bowl 文档',
  tagline: '面向版本化卷与隔离沙箱的控制面与命令行工具',
  url: 'https://bowl.local',
  baseUrl: '/',

  onBrokenLinks: 'throw',

  i18n: {
    defaultLocale: 'zh-Hans',
    locales: ['zh-Hans'],
  },

  markdown: {
    format: 'detect',
    hooks: {
      onBrokenMarkdownLinks: 'throw',
    },
  },

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          path: './docs',
          routeBasePath: '/',
          sidebarPath: require.resolve('./sidebars.js'),
        },
        blog: false,
        pages: false,
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      navbar: {
        title: 'Bowl',
        items: [
          {
            to: '/',
            label: '概览',
            position: 'left',
            activeBaseRegex: '^/$|^/architecture$',
          },
          {
            to: '/getting-started',
            label: '快速上手',
            position: 'left',
          },
          {
            to: '/guide/sandboxes',
            label: '使用指南',
            position: 'left',
          },
          {
            to: '/reference/cli',
            label: '命令参考',
            position: 'left',
          },
        ],
      },
      footer: {
        style: 'light',
        links: [
          {
            title: '入门',
            items: [
              {label: 'Bowl 简介', to: '/'},
              {label: '架构概览', to: '/architecture'},
              {label: '快速上手', to: '/getting-started'},
              {label: '部署与配置', to: '/deployment'},
            ],
          },
          {
            title: '参考与排障',
            items: [
              {label: '命令参考', to: '/reference/cli'},
              {label: 'HTTP API 参考', to: '/reference/http-api'},
              {label: '运维与后台任务', to: '/reference/operations-and-tasks'},
              {label: '故障排查与 FAQ', to: '/reference/troubleshooting-and-faq'},
            ],
          },
        ],
        copyright: `Copyright © ${new Date().getFullYear()} Bowl`,
      },
    }),
};

module.exports = config;
