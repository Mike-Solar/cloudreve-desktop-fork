#include "helper.h"

#include <KAbstractFileItemActionPlugin>
#include <KFileItemListProperties>
#include <KPluginFactory>
#include <QDesktopServices>
#include <QMenu>

class CloudreveActionPlugin : public KAbstractFileItemActionPlugin
{
    Q_OBJECT

public:
    explicit CloudreveActionPlugin(QObject *parent, const QList<QVariant> &)
        : KAbstractFileItemActionPlugin(parent)
    {
        connect(CloudreveDolphinHelper::instance(), &CloudreveDolphinHelper::actionResult,
                this, [](const QJsonObject &result) {
                    const auto url = result.value(QStringLiteral("url")).toString();
                    if (!url.isEmpty()) {
                        QDesktopServices::openUrl(QUrl(url));
                    }
                });
    }

    QList<QAction *> actions(const KFileItemListProperties &properties, QWidget *parent) override
    {
        if (!properties.isLocal()) {
            return {};
        }
        const auto urls = properties.urlList();
        for (const auto &url : urls) {
            if (!CloudreveDolphinHelper::instance()->insideCloudreve(url.toLocalFile())) {
                return {};
            }
        }

        auto menu = new QMenu(parent);
        menu->setTitle(QStringLiteral("Cloudreve"));
        menu->setIcon(QIcon::fromTheme(QStringLiteral("folder-cloud")));
        auto helper = CloudreveDolphinHelper::instance();

        auto add = [this, menu, helper, urls](const QString &title, const QString &icon,
                                              const QString &action, bool enabled = true) {
            auto item = menu->addAction(QIcon::fromTheme(icon), title);
            item->setEnabled(enabled);
            connect(item, &QAction::triggered, this, [helper, action, urls] {
                for (const auto &url : urls) {
                    helper->requestAction(action, url.toLocalFile());
                }
            });
        };
        add(QStringLiteral("View online"), QStringLiteral("internet-web-browser"),
            QStringLiteral("view_online"), urls.size() == 1);
        add(QStringLiteral("Download to this device"), QStringLiteral("download"),
            QStringLiteral("hydrate"));
        add(QStringLiteral("Remove download"), QStringLiteral("edit-clear"),
            QStringLiteral("evict"));
        add(QStringLiteral("Sync now"), QStringLiteral("view-refresh"),
            QStringLiteral("sync"));
        add(QStringLiteral("Open Cloudreve"), QStringLiteral("folder-cloud"),
            QStringLiteral("open_app"));
        return {menu->menuAction()};
    }
};

K_PLUGIN_CLASS_WITH_JSON(CloudreveActionPlugin, "action.json")

#include "action.moc"
