#include "helper.h"

#include <KOverlayIconPlugin>

class CloudreveOverlayPlugin : public KOverlayIconPlugin
{
    Q_PLUGIN_METADATA(IID "org.cloudreve.dolphin.overlay" FILE "overlay.json")
    Q_OBJECT

public:
    CloudreveOverlayPlugin()
    {
        auto helper = CloudreveDolphinHelper::instance();
        connect(helper, &CloudreveDolphinHelper::statusChanged, this,
                [this](const QUrl &url, const QJsonObject &) {
                    Q_EMIT overlaysChanged(url, overlays(url.toLocalFile()));
                });
        connect(helper, &CloudreveDolphinHelper::refreshed, this, [this] {
            for (const auto &path : watched) {
                CloudreveDolphinHelper::instance()->requestStatus(path);
                Q_EMIT overlaysChanged(QUrl::fromLocalFile(path), overlays(path));
            }
        });
    }

    QStringList getOverlays(const QUrl &url) override
    {
        if (!url.isLocalFile()) {
            return {};
        }
        const auto path = url.toLocalFile();
        watched.insert(path);
        CloudreveDolphinHelper::instance()->requestStatus(path);
        return overlays(path);
    }

private:
    QStringList overlays(const QString &path) const
    {
        const auto status = CloudreveDolphinHelper::instance()->status(path);
        if (status.isEmpty()) {
            return {};
        }
        QStringList icons;
        const auto state = status.value(QStringLiteral("state")).toString();
        if (state == QStringLiteral("conflict")) {
            icons << QStringLiteral("vcs-conflicting");
        } else if (state == QStringLiteral("syncing")) {
            icons << QStringLiteral("vcs-update-required");
        } else if (state == QStringLiteral("cached")) {
            icons << QStringLiteral("vcs-normal");
        } else {
            icons << QStringLiteral("folder-cloud");
        }
        if (status.value(QStringLiteral("offline")).toBool()) {
            icons << QStringLiteral("network-offline");
        }
        if (status.value(QStringLiteral("shared")).toBool()) {
            icons << QStringLiteral("document-share");
        }
        if (status.value(QStringLiteral("no_access")).toBool()) {
            icons << QStringLiteral("object-locked");
        }
        return icons;
    }

    QSet<QString> watched;
};

#include "overlay.moc"
