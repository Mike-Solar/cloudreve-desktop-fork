#include "helper.h"

#include <QDir>
#include <QJsonArray>
#include <QJsonDocument>
#include <QStandardPaths>
#include <unistd.h>

CloudreveDolphinHelper::CloudreveDolphinHelper()
{
    connect(&socket, &QLocalSocket::connected, this, [this] {
        send({{QStringLiteral("command"), QStringLiteral("roots")}});
    });
    connect(&socket, &QLocalSocket::readyRead, this, [this] {
        buffer += socket.readAll();
        while (true) {
            const int newline = buffer.indexOf('\n');
            if (newline < 0) {
                break;
            }
            const auto line = buffer.left(newline);
            buffer.remove(0, newline + 1);
            const auto value = QJsonDocument::fromJson(line).object();
            if (value.contains(QStringLiteral("roots"))) {
                roots.clear();
                for (const auto &root : value.value(QStringLiteral("roots")).toArray()) {
                    roots.insert(root.toString());
                }
            } else if (value.contains(QStringLiteral("state"))) {
                const auto path = value.value(QStringLiteral("path")).toString();
                pending.remove(path);
                statuses.insert(path, value);
                Q_EMIT statusChanged(QUrl::fromLocalFile(path), value);
            } else if (value.value(QStringLiteral("event")).toString() == QStringLiteral("refresh")) {
                pending.clear();
                statuses.clear();
                Q_EMIT refreshed();
            } else if (value.contains(QStringLiteral("url")) || value.contains(QStringLiteral("ok"))) {
                Q_EMIT actionResult(value);
            }
        }
    });
    connect(&socket, &QLocalSocket::disconnected, this, [this] {
        pending.clear();
        statuses.clear();
    });
    connect(&socket, &QLocalSocket::errorOccurred, this, [this](QLocalSocket::LocalSocketError) {
        QTimer::singleShot(2000, this, &CloudreveDolphinHelper::connectSocket);
    });
    connectSocket();
}

CloudreveDolphinHelper *CloudreveDolphinHelper::instance()
{
    static CloudreveDolphinHelper helper;
    return &helper;
}

void CloudreveDolphinHelper::connectSocket()
{
    if (socket.state() != QLocalSocket::UnconnectedState) {
        return;
    }
    auto path = QStandardPaths::writableLocation(QStandardPaths::RuntimeLocation);
    if (path.isEmpty()) {
        path = QDir::temp().filePath(QStringLiteral("cloudreve-desktop-%1").arg(static_cast<quint32>(getuid())));
    } else {
        path += QStringLiteral("/cloudreve-desktop");
    }
    socket.connectToServer(path + QStringLiteral("/shell.sock"));
}

bool CloudreveDolphinHelper::connected() const
{
    return socket.state() == QLocalSocket::ConnectedState;
}

bool CloudreveDolphinHelper::insideCloudreve(const QString &path) const
{
    for (const auto &root : roots) {
        if (path == root || path.startsWith(root + QLatin1Char('/'))) {
            return true;
        }
    }
    return false;
}

QJsonObject CloudreveDolphinHelper::status(const QString &path) const
{
    return statuses.value(path);
}

void CloudreveDolphinHelper::requestStatus(const QString &path)
{
    if (!connected() || pending.contains(path)) {
        return;
    }
    pending.insert(path);
    send({{QStringLiteral("command"), QStringLiteral("status")},
          {QStringLiteral("path"), path}});
}

void CloudreveDolphinHelper::requestAction(const QString &action, const QString &path)
{
    send({{QStringLiteral("command"), QStringLiteral("action")},
          {QStringLiteral("action"), action},
          {QStringLiteral("path"), path}});
}

void CloudreveDolphinHelper::send(const QJsonObject &request)
{
    if (!connected()) {
        return;
    }
    socket.write(QJsonDocument(request).toJson(QJsonDocument::Compact));
    socket.write("\n");
    socket.flush();
}
