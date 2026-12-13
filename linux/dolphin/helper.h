#pragma once

#include <QHash>
#include <QJsonObject>
#include <QLocalSocket>
#include <QSet>
#include <QTimer>
#include <QUrl>

class CloudreveDolphinHelper : public QObject
{
    Q_OBJECT

public:
    static CloudreveDolphinHelper *instance();

    bool connected() const;
    bool insideCloudreve(const QString &path) const;
    QJsonObject status(const QString &path) const;

    void requestStatus(const QString &path);
    void requestAction(const QString &action, const QString &path);

Q_SIGNALS:
    void statusChanged(const QUrl &url, const QJsonObject &status);
    void refreshed();
    void actionResult(const QJsonObject &result);

private:
    CloudreveDolphinHelper();
    void connectSocket();
    void send(const QJsonObject &request);

    QLocalSocket socket;
    QByteArray buffer;
    QTimer reconnect;
    QSet<QString> roots;
    QSet<QString> pending;
    QHash<QString, QJsonObject> statuses;
};
