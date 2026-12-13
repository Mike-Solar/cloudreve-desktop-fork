cmake_minimum_required(VERSION 3.16)
project(cloudreve-dolphin)

set(QT_MAJOR_VERSION 6)
find_package(ECM REQUIRED CONFIG)
set(CMAKE_MODULE_PATH ${ECM_MODULE_PATH})
find_package(KF6 REQUIRED COMPONENTS CoreAddons KIO)
find_package(Qt6 REQUIRED COMPONENTS Core Network Gui Widgets)

include(KDEInstallDirs)
include(KDECMakeSettings)
include(KDECompilerSettings)

add_library(cloudreve_dolphin_overlay MODULE
    helper.cpp
    overlay.cpp)
target_link_libraries(cloudreve_dolphin_overlay
    KF6::CoreAddons
    KF6::KIOCore
    KF6::KIOWidgets
    Qt6::Network
    Qt6::Gui)
install(TARGETS cloudreve_dolphin_overlay DESTINATION ${KDE_INSTALL_PLUGINDIR}/kf6/overlayicon)

add_library(cloudreve_dolphin_actions MODULE
    helper.cpp
    action.cpp)
target_link_libraries(cloudreve_dolphin_actions
    KF6::CoreAddons
    KF6::KIOCore
    KF6::KIOWidgets
    Qt6::Network
    Qt6::Gui
    Qt6::Widgets)
install(TARGETS cloudreve_dolphin_actions DESTINATION ${KDE_INSTALL_PLUGINDIR}/kf6/kfileitemaction)
