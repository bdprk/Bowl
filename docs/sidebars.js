// @ts-check

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docsSidebar: [
    {
      type: 'category',
      label: '概览',
      collapsed: false,
      items: ['index', 'architecture'],
    },
    {
      type: 'category',
      label: '入门',
      collapsed: false,
      items: ['getting-started', 'deployment'],
    },
    {
      type: 'category',
      label: '使用指南',
      collapsed: false,
      items: [
        'guide/images',
        'guide/volumes',
        'guide/volume-mounts-and-fs',
        'guide/sandboxes',
        'guide/egress-and-secrets',
        'guide/ingress',
      ],
    },
    {
      type: 'category',
      label: '参考与排障',
      collapsed: false,
      items: [
        'reference/cli',
        'reference/http-api',
        'reference/operations-and-tasks',
        'reference/troubleshooting-and-faq',
      ],
    },
  ],
};

module.exports = sidebars;
